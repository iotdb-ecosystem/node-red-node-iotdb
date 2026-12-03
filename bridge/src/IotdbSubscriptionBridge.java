import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.*;

import org.apache.iotdb.session.subscription.consumer.ISubscriptionTreePullConsumer;
import org.apache.iotdb.session.subscription.consumer.ISubscriptionTablePullConsumer;
import org.apache.iotdb.session.subscription.consumer.tree.SubscriptionTreePullConsumerBuilder;
import org.apache.iotdb.session.subscription.consumer.tree.SubscriptionTreePullConsumer;
import org.apache.iotdb.session.subscription.consumer.table.SubscriptionTablePullConsumerBuilder;
import org.apache.iotdb.session.subscription.consumer.table.SubscriptionTablePullConsumer;
import org.apache.iotdb.session.subscription.payload.SubscriptionMessage;
import org.apache.iotdb.session.subscription.payload.SubscriptionRecordHandler.SubscriptionResultSet;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.utils.Binary;
import org.apache.iotdb.rpc.subscription.payload.poll.TopicProgress;

/** Private pipe protocol. Never expose this process as a network service. */
public final class IotdbSubscriptionBridge {
  // Protected SDK extension points let us explicitly NACK in-flight data before
  // a graceful close. Otherwise server recycling can take ten minutes by default.
  static final class ReleasingTreeConsumer extends SubscriptionTreePullConsumer {
    ReleasingTreeConsumer(SubscriptionTreePullConsumerBuilder builder) { super(builder); }
    void release(Iterable<SubscriptionMessage> messages) { super.nack(messages); }
    boolean hasAvailableProvider() { return !super.getAvailableDataNodeIds().isEmpty(); }
  }
  static final class ReleasingTableConsumer extends SubscriptionTablePullConsumer {
    ReleasingTableConsumer(SubscriptionTablePullConsumerBuilder builder) { super(builder); }
    void release(Iterable<SubscriptionMessage> messages) { super.nack(messages); }
    boolean hasAvailableProvider() { return !super.getAvailableDataNodeIds().isEmpty(); }
  }
  private ReleasingTreeConsumer tree;
  private ReleasingTableConsumer table;
  private String password = "";
  private String topic;
  private String model;
  private int pollMs, maxInFlight, maxRows, maxBytes;
  private final Map<String, List<SubscriptionMessage>> pending = new LinkedHashMap<>();
  private final Set<Object> pendingContexts = new HashSet<>();
  private final Set<String> committed = new LinkedHashSet<>();
  private final Set<SubscriptionMessage> held = new LinkedHashSet<>();
  private final PrintStream output = System.out;

  private Object init(String[] fields) throws Exception {
    if (tree != null || table != null) throw new IllegalStateException("ALREADY_OPEN");
    if (fields.length != 16) throw new IllegalArgumentException("INVALID_INIT");
    String host = fields[2];
    int port = Integer.parseInt(fields[3]);
    String user = fields[4];
    password = fields[5];
    model = fields[6];
    topic = fields[7];
    String group = fields[8], consumer = fields[9];
    pollMs = Integer.parseInt(fields[10]);
    maxInFlight = Integer.parseInt(fields[11]);
    maxRows = Integer.parseInt(fields[12]);
    maxBytes = Integer.parseInt(fields[13]);
    int connectMs = Integer.parseInt(fields[14]);
    String fileDir = fields[15];
    if (model.equals("tree")) {
      tree = new ReleasingTreeConsumer(new SubscriptionTreePullConsumerBuilder().host(host).port(port)
          .username(user).password(password).consumerGroupId(group).consumerId(consumer)
          .autoCommit(false).maxPollParallelism(1).connectionTimeoutInMs(connectMs)
          .heartbeatIntervalMs(3000).endpointsSyncIntervalMs(10000)
          .fileSaveDir(fileDir));
      tree.open();
      tree.subscribe(topic);
    } else if (model.equals("table")) {
      table = new ReleasingTableConsumer(new SubscriptionTablePullConsumerBuilder().host(host).port(port)
          .username(user).password(password).consumerGroupId(group).consumerId(consumer)
          .autoCommit(false).maxPollParallelism(1).connectionTimeoutInMs(connectMs)
          .heartbeatIntervalMs(3000).endpointsSyncIntervalMs(10000)
          .fileSaveDir(fileDir));
      table.open();
      table.subscribe(topic);
    } else throw new IllegalArgumentException("INVALID_MODEL");
    return Map.of("model", model, "topic", topic, "consumerId", consumer, "consumerGroupId", group);
  }

  private Object poll() throws Exception {
    if (tree == null && table == null) throw new IllegalStateException("NOT_OPEN");
    health();
    if (pending.size() >= maxInFlight) return Map.of("blocked", true);
    List<SubscriptionMessage> received = tree != null ? tree.poll(Duration.ofMillis(pollMs)) : table.poll(Duration.ofMillis(pollMs));
    // The SDK can turn a failed network poll into an empty result. An empty
    // provider set must not be reported to Node-RED as a healthy idle topic.
    health();
    held.addAll(received);
    List<SubscriptionMessage> fresh = new ArrayList<>();
    Set<Object> seen = new HashSet<>(pendingContexts);
    long estimated = 0;
    for (SubscriptionMessage message : received) {
      if (seen.add(message.getCommitContext())) {
        estimated += message.estimateSize();
        if (estimated > maxBytes) throw new IllegalStateException("BATCH_LIMIT: subscription batch exceeds configured bytes; not committed");
        fresh.add(message);
      }
    }
    if (fresh.isEmpty()) return Map.of("empty", true);
    List<Object> rows = new ArrayList<>();
    Map<String, Object> schemas = new LinkedHashMap<>();
    for (SubscriptionMessage message : fresh) {
      // Record messages only. A TsFile/unsupported payload is never ACKed.
      if (message.getMessageType() != 0) throw new IllegalStateException("UNSUPPORTED_PAYLOAD: configure a record/SessionDataSets topic");
      for (var resultSet : message.getResultSets()) {
        if (!(resultSet instanceof SubscriptionResultSet records)) throw new IllegalStateException("UNSUPPORTED_SDK: expected a subscription record result set");
        Tablet tablet = records.getTablet();
        String source = model.equals("tree") ? tablet.getDeviceId() : records.getDatabaseName() + "." + records.getTableName();
        List<Object> columns = new ArrayList<>();
        for (var schema : tablet.getSchemas()) columns.add(Map.of("name", schema.getMeasurementName(), "type", schema.getType().name()));
        schemas.put(source, columns);
        for (int r = 0; r < tablet.getRowSize(); r++) {
          if (rows.size() >= maxRows) throw new IllegalStateException("BATCH_LIMIT: subscription batch exceeds configured rows; not committed");
          Map<String, Object> values = new LinkedHashMap<>();
          for (int c = 0; c < tablet.getSchemas().size(); c++) {
            var schema = tablet.getSchemas().get(c);
            values.put(schema.getMeasurementName(), tablet.isNull(r, c) ? null : convert(tablet.getValue(r, c), schema.getType().name()));
          }
          Map<String, Object> row = new LinkedHashMap<>();
          row.put("source", source);
          row.put("timestamp", records.isTimeSelected() ? Long.toString(tablet.getTimestamp(r)) : null);
          row.put("values", values);
          rows.add(row);
        }
      }
    }
    String token = UUID.randomUUID().toString();
    Map<String, Object> result = Map.of("token", token, "rows", rows, "schemas", schemas, "messageCount", fresh.size());
    if (json(result).getBytes(StandardCharsets.UTF_8).length > maxBytes) throw new IllegalStateException("BATCH_LIMIT: encoded batch exceeds configured bytes; not committed");
    pending.put(token, fresh);
    for (SubscriptionMessage message : fresh) pendingContexts.add(message.getCommitContext());
    return result;
  }

  private Object ack(String token) throws Exception {
    health();
    if (committed.contains(token)) return Map.of("duplicate", true);
    List<SubscriptionMessage> messages = pending.get(token);
    if (messages == null) throw new IllegalArgumentException("UNKNOWN_ACK: expired or foreign acknowledgement token");
    if (tree != null) tree.commitSync(messages); else table.commitSync(messages);
    pending.remove(token);
    held.removeAll(messages);
    for (SubscriptionMessage message : messages) {
      pendingContexts.remove(message.getCommitContext());
      message.removeUserData();
    }
    committed.add(token);
    if (committed.size() > 1024) committed.remove(committed.iterator().next());
    return Map.of("committed", true);
  }

  private Object health() {
    boolean available = tree != null ? tree.hasAvailableProvider() : table != null && table.hasAvailableProvider();
    if (!available) throw new IllegalStateException("CONNECTION_LOST: no available subscription provider; recovery must be verified before resubscription");
    return Map.of("available", true);
  }

  private void close() throws Exception {
    // TimechoDB 2.0.12.1 implicitly unsubscribes on CLOSE, and on inactivity.
    // NACK releases held messages but does not make group progress durable.
    try {
      if (!held.isEmpty()) {
        if (tree != null) tree.release(held); else if (table != null) table.release(held);
      }
    } finally {
      try { if (tree != null) tree.close(); }
      finally { if (table != null) table.close(); pending.clear(); pendingContexts.clear(); held.clear(); }
    }
  }

  private Object progress() throws Exception {
    TopicProgress current = tree != null ? tree.positions(topic) : table.positions(topic);
    TopicProgress committed = tree != null ? tree.committedPositions(topic) : table.committedPositions(topic);
    ByteBuffer encoded = TopicProgress.serialize(current);
    byte[] bytes = new byte[encoded.remaining()]; encoded.get(bytes);
    return Map.of("current", String.valueOf(current), "committed", String.valueOf(committed), "checkpoint", Base64.getEncoder().encodeToString(bytes));
  }

  private static Object convert(Object value, String type) {
    if (value == null) return null;
    if (type.equals("INT64") || type.equals("TIMESTAMP")) return value.toString();
    if (type.equals("DATE")) return value.toString();
    if (value instanceof Binary binary) {
      if (type.equals("BLOB")) return "0x" + HexFormat.of().formatHex(binary.getValues());
      if (type.equals("TEXT") || type.equals("STRING")) return binary.getStringValue(StandardCharsets.UTF_8);
      throw new IllegalArgumentException("UNSUPPORTED_TYPE: " + type);
    }
    if (value instanceof Float n && !Float.isFinite(n)) return n.toString();
    if (value instanceof Double n && !Double.isFinite(n)) return n.toString();
    if (value instanceof Number || value instanceof Boolean || value instanceof String) return value;
    throw new IllegalArgumentException("UNSUPPORTED_TYPE: " + type);
  }

  private static String json(Object value) {
    if (value == null) return "null";
    if (value instanceof Boolean || value instanceof Number) return value.toString();
    if (value instanceof Map<?, ?> map) {
      StringJoiner joiner = new StringJoiner(",", "{", "}");
      for (var entry : map.entrySet()) joiner.add(json(entry.getKey().toString()) + ":" + json(entry.getValue()));
      return joiner.toString();
    }
    if (value instanceof Iterable<?> list) {
      StringJoiner joiner = new StringJoiner(",", "[", "]");
      for (Object element : list) joiner.add(json(element));
      return joiner.toString();
    }
    StringBuilder out = new StringBuilder("\"");
    for (char c : value.toString().toCharArray()) {
      if (c == '"' || c == '\\') out.append('\\').append(c);
      else if (c < 32) out.append(String.format("\\u%04x", (int) c));
      else out.append(c);
    }
    return out.append('"').toString();
  }

  private void run() throws Exception {
    // SDK loggers must never write to the protocol stream.
    System.setOut(System.err);
    BufferedReader input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    try {
      String line;
      while ((line = input.readLine()) != null) {
        if (line.length() > 65536) throw new IllegalArgumentException("REQUEST_LIMIT");
        String[] fields = line.split("\t", -1);
        int id = Integer.parseInt(fields[0]);
        String action = fields[1];
        try {
          for (int i = 2; i < fields.length; i++) fields[i] = new String(Base64.getDecoder().decode(fields[i]), StandardCharsets.UTF_8);
          Object result = switch (action) {
            case "init" -> init(fields);
            case "poll" -> poll();
            case "health" -> health();
            case "ack" -> ack(fields[2]);
            case "release" -> {
              int count = held.size();
              if (tree != null) tree.release(held); else table.release(held);
              held.clear(); pending.clear(); pendingContexts.clear();
              yield Map.of("released", count);
            }
            case "progress" -> progress();
            case "seekbegin" -> { if (tree != null) tree.seekToBeginning(topic); else table.seekToBeginning(topic); yield progress(); }
            case "seekend" -> { if (tree != null) tree.seekToEnd(topic); else table.seekToEnd(topic); yield progress(); }
            case "seekafter" -> {
              TopicProgress checkpoint = TopicProgress.deserialize(ByteBuffer.wrap(Base64.getDecoder().decode(fields[2])));
              if (tree != null) tree.seekAfter(topic, checkpoint); else table.seekAfter(topic, checkpoint);
              yield progress();
            }
            case "seekat" -> {
              TopicProgress checkpoint = TopicProgress.deserialize(ByteBuffer.wrap(Base64.getDecoder().decode(fields[2])));
              if (tree != null) tree.seek(topic, checkpoint); else table.seek(topic, checkpoint);
              yield progress();
            }
            case "unsubscribe" -> {
              if (tree != null) tree.unsubscribe(topic); else if (table != null) table.unsubscribe(topic);
              yield Map.of("unsubscribed", true);
            }
            case "close" -> { close(); yield Map.of("closed", true); }
            default -> throw new IllegalArgumentException("INVALID_ACTION");
          };
          output.println(json(Map.of("id", id, "result", result)));
        } catch (Throwable error) {
          String detail = String.valueOf(error.getMessage());
          if (!password.isEmpty()) detail = detail.replace(password, "[redacted]");
          if (detail.length() > 600) detail = detail.substring(0, 600);
          output.println(json(Map.of("id", id, "error", Map.of("code", "BRIDGE_ERROR", "message", detail))));
        }
        output.flush();
        if (action.equals("close")) return;
      }
    } finally { close(); }
  }

  public static void main(String[] args) throws Exception {
    new IotdbSubscriptionBridge().run();
  }
}
