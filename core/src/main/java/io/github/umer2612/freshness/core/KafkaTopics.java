package io.github.umer2612.freshness.core;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;

/** Recreates the benchmark topics so every run starts from empty streams. */
public final class KafkaTopics {
  private static final long TIMEOUT_S = 30;

  private KafkaTopics() {}

  public static void recreate(String bootstrap, int partitions) {
    try (Admin admin =
        Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
      Set<String> existing = admin.listTopics().names().get(TIMEOUT_S, TimeUnit.SECONDS);
      List<String> ours = List.of(Topics.CATALOG_BULK, Topics.PRICE_HOT);
      List<String> toDelete = ours.stream().filter(existing::contains).toList();
      if (!toDelete.isEmpty()) {
        admin.deleteTopics(toDelete).all().get(TIMEOUT_S, TimeUnit.SECONDS);
        waitUntilGone(admin, toDelete);
      }
      List<NewTopic> topics =
          ours.stream().map(t -> new NewTopic(t, partitions, (short) 1)).toList();
      admin.createTopics(topics).all().get(TIMEOUT_S, TimeUnit.SECONDS);
    } catch (ExecutionException | TimeoutException e) {
      throw new IllegalStateException("could not recreate topics on " + bootstrap, e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while recreating topics", e);
    }
  }

  private static void waitUntilGone(Admin admin, List<String> topics)
      throws ExecutionException, TimeoutException, InterruptedException {
    for (int i = 0; i < 100; i++) {
      Set<String> names = admin.listTopics().names().get(TIMEOUT_S, TimeUnit.SECONDS);
      if (topics.stream().noneMatch(names::contains)) {
        return;
      }
      Thread.sleep(100);
    }
    throw new TimeoutException("topics still present after delete: " + topics);
  }
}
