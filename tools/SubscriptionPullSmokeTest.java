import java.time.Duration;
import java.util.List;

import org.apache.iotdb.session.subscription.consumer.ISubscriptionTreePullConsumer;
import org.apache.iotdb.session.subscription.consumer.tree.SubscriptionTreePullConsumerBuilder;
import org.apache.iotdb.session.subscription.payload.SubscriptionMessage;
import org.apache.tsfile.read.query.dataset.ResultSet;

public final class SubscriptionPullSmokeTest {
  private SubscriptionPullSmokeTest() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 5) {
      throw new IllegalArgumentException(
          "Usage: <host> <port> <topic> <consumer-group-id> <consumer-id>");
    }

    String password = System.getenv("IOTDB_TEST_PASSWORD");
    if (password == null || password.isBlank()) {
      throw new IllegalStateException("Set IOTDB_TEST_PASSWORD in the process environment.");
    }

    String topic = args[2];
    String groupId = args[3];
    String consumerId = args[4];
    ISubscriptionTreePullConsumer consumer = new SubscriptionTreePullConsumerBuilder()
        .host(args[0])
        .port(Integer.parseInt(args[1]))
        .username("root")
        .password(password)
        .consumerGroupId(groupId)
        .consumerId(consumerId)
        .autoCommit(false)
        .build();

    boolean opened = false;
    boolean subscribed = false;
    try {
      consumer.open();
      opened = true;
      consumer.subscribe(topic);
      subscribed = true;
      System.out.printf("opened consumer=%s group=%s topic=%s autoCommit=false%n",
          consumer.getConsumerId(), consumer.getConsumerGroupId(), topic);

      List<SubscriptionMessage> messages = List.of();
      for (int attempt = 0; attempt < 3 && messages.isEmpty(); attempt++) {
        messages = consumer.poll(Duration.ofSeconds(5));
      }
      if (messages.isEmpty()) {
        throw new IllegalStateException("No subscription messages arrived within 15 seconds.");
      }

      int rowCount = 0;
      for (SubscriptionMessage message : messages) {
        System.out.printf("messageType=%s estimatedBytes=%d%n",
            message.getMessageType(), message.estimateSize());
        for (ResultSet resultSet : message.getResultSets()) {
          try (resultSet) {
            var metadata = resultSet.getMetadata();
            while (resultSet.next()) {
              rowCount++;
              if (metadata.getColumnType(1).name().equals("INT64")
                  && metadata.getColumnType(2).name().equals("FLOAT")) {
                System.out.printf("rowTime=%d temperature=%s%n",
                    resultSet.getLong(1), resultSet.getFloat(2));
              }
            }
          }
        }
      }
      if (rowCount == 0) {
        throw new IllegalStateException("Received messages, but no record rows were present.");
      }
      System.out.printf("receivedMessages=%d receivedRows=%d%n", messages.size(), rowCount);

      consumer.commitSync(messages);
      System.out.println("manualCommit=success");

      List<SubscriptionMessage> afterCommit = consumer.poll(Duration.ofSeconds(2));
      System.out.printf("messagesAfterCommit=%d%n", afterCommit.size());
    } finally {
      if (opened) {
        try {
          if (subscribed) {
            consumer.unsubscribe(topic);
          }
        } finally {
          consumer.close();
        }
      }
    }
  }
}
