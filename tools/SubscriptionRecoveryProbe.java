import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import org.apache.iotdb.session.subscription.consumer.tree.SubscriptionTreePullConsumerBuilder;
import org.apache.iotdb.session.subscription.consumer.table.SubscriptionTablePullConsumerBuilder;
import org.apache.iotdb.session.subscription.consumer.ISubscriptionTreePullConsumer;
import org.apache.iotdb.session.subscription.consumer.ISubscriptionTablePullConsumer;
import org.apache.iotdb.session.subscription.payload.SubscriptionRecordHandler.SubscriptionResultSet;

/** Research-only public SDK network probe. Credentials arrive over stdin. */
class SubscriptionRecoveryProbe {
  public static void main(String[] args) throws Exception {
    PrintStream protocol = System.out;
    System.setOut(System.err);
    BufferedReader input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    String[] fields = input.readLine().split("\t", -1);
    for (int i = 0; i < fields.length; i++) fields[i] = new String(Base64.getDecoder().decode(fields[i]), StandardCharsets.UTF_8);
    ISubscriptionTreePullConsumer tree = null;
    ISubscriptionTablePullConsumer table = null;
    try {
      // Keep the SDK's documented 120-second endpoint-sync default. The test
      // must finish before it could discover and bypass the local fault proxy.
      if (fields[4].equals("tree")) {
        tree = new SubscriptionTreePullConsumerBuilder().host(fields[0]).port(Integer.parseInt(fields[1]))
            .username(fields[2]).password(fields[3]).consumerGroupId(fields[6]).consumerId(fields[7])
            .autoCommit(false).connectionTimeoutInMs(10000).heartbeatIntervalMs(3000)
            .endpointsSyncIntervalMs(120000).maxPollParallelism(1).build();
        tree.open(); tree.subscribe(fields[5]);
      } else {
        table = new SubscriptionTablePullConsumerBuilder().host(fields[0]).port(Integer.parseInt(fields[1]))
            .username(fields[2]).password(fields[3]).consumerGroupId(fields[6]).consumerId(fields[7])
            .autoCommit(false).connectionTimeoutInMs(10000).heartbeatIntervalMs(3000)
            .endpointsSyncIntervalMs(120000).maxPollParallelism(1).build();
        table.open(); table.subscribe(fields[5]);
      }
      protocol.println("{\"event\":\"ready\"}");
      long end = System.nanoTime() + Duration.ofSeconds(85).toNanos();
      while (System.nanoTime() < end && !input.ready()) {
        var messages = tree != null ? tree.poll(Duration.ofMillis(500)) : table.poll(Duration.ofMillis(500));
        if (messages.isEmpty()) protocol.println("{\"event\":\"empty\"}");
        for (var message : messages) {
          for (var result : message.getResultSets()) {
            var tablet = ((SubscriptionResultSet) result).getTablet();
            for (int column = 0; column < tablet.getSchemas().size(); column++) {
              if (!tablet.getSchemas().get(column).getMeasurementName().equals("counter")) continue;
              for (int row = 0; row < tablet.getRowSize(); row++) {
                if (!tablet.isNull(row, column)) protocol.println("{\"event\":\"data\",\"counter\":\"" + tablet.getValue(row, column) + "\"}");
              }
            }
          }
        }
        if (!messages.isEmpty()) {
          if (tree != null) tree.commitSync(messages); else table.commitSync(messages);
          protocol.println("{\"event\":\"acked\"}");
        }
        protocol.flush();
      }
    } catch (Throwable error) {
      // Type only: raw SDK text may carry credentials or internal topology.
      protocol.println("{\"event\":\"failure\",\"type\":\"" + error.getClass().getSimpleName() + "\"}");
    } finally {
      if (tree != null) tree.close();
      if (table != null) table.close();
    }
  }
}
