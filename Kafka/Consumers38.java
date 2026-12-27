package it.polimi.nsds.kafka.ev_lab26.eval;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.*;

// Group number: 38
// Group members: 10917055 - Giacomo Mario Sironi
//                10830176 - Andrea Giovanelli
//                11233790 - Diego Terres


// How many partitions can the topics "temperature" and "humidity" have?
// The topics "temperature" and "humidity" can have any number of partitions.
// The number of partitions should be less or equal to the number of keys to avoid having empty partitions. But, there is no upper constraint.

// Is there any relation between the number of partitions in "temperature" and "humidity"?
// No, but it is recommended to have the same number of partitions to have better data distribution .

// Is it possible to have more than one instance of Monitor? Yes
// If so, what is the relation between their group id?
// The group ids should be different to ensure that each instance processes the messages independently.
// Or the same if I want each instance to process different partitions of the same topic in the same group.


// How many partitions can the topic "alerts" have?
// The topic "alerts" can have any number of partitions, but it is recommended to have less or equal partitions than keys in order to avoid empty partitions.

// Is it possible to have more than one instance of Reactor? Yes
// If so, what is the relation between their group id?
// The group ids should be different to ensure that each instance processes the messages independently.
// Or the same if I want each instance to process different partitions of the same topic in the same group and distribute computational load.

// How many partitions can the topic "processedAlerts" have?
// The topic "processedAlerts" can have any number of partitions, but it is recommended to have less or equal partitions than keys in order to avoid empty partitions.

// Which additional topics, if any, do you use? How many partitions can they have?
// I've used a temporaryAlerts topic to store the alerts that have been processed by the first reaction and must be processed by the second reaction.
// I can have any number of partitions, but it is recommended to have less or equal partitions than keys in order to avoid empty partitions.

public class Consumers38 {
    public static void main(String[] args) {
        String serverAddr = "localhost:9092";
        int stage = Integer.parseInt(args[0]);
        String groupId = args[1];
        switch (stage) {
            case 1:
                new Monitor(serverAddr, groupId).execute();
                break;
            case 2:
                new Reactor(serverAddr, groupId).execute();
                break;
            default:
                System.err.println("Wrong stage");
        }
    }

    // Simulates the first reaction of the system to an alert (provided, do not modify)
    private static void reaction1(String room, String alert) {
        System.out.println("[reaction1] room=" + room + " " + alert);
    }

    // Simulates the second reaction of the system to an alert (provided, do not modify)
    private static void reaction2(String room, String alert) {
        System.out.println("[reaction2] room=" + room + " " + alert);
    }

    private static class Monitor {
        private final String serverAddr;
        private final String consumerGroupId;

        private static final String temperaturesTopic = "temperature";
        private static final String humiditiesTopic = "humidity";
        private static final String outputTopic = "alerts";

        private static final int windowSize = 3;
        private static final double temperatureThreshold = 28;
        private static final double humidityThreshold = 40;

        public Monitor(String serverAddr, String consumerGroupId) {
            this.serverAddr = serverAddr;
            this.consumerGroupId = consumerGroupId;
        }

        public void execute() {
            // Consumer
            final Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, RangeAssignor.class.getName());
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(true));


            KafkaConsumer<String, Integer> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(Arrays.asList(temperaturesTopic, humiditiesTopic));

            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());


            final KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps);

            final Map<String, List<Integer>> windowSums_temperatures = new HashMap<>();
            final Map<String, List<Integer>> windowsSums_humidity = new HashMap<>();
            while (true) {
                final ConsumerRecords<String, Integer> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
                for (final ConsumerRecord<String, Integer> record : records) {
                    final String key = record.key();
                    final Integer value = record.value();
                    System.out.println("[MONITOR] Received partition:" + record.partition() + " topic: " + record.topic() + " key: " + key + " value: " + value);

                    if(windowSums_temperatures.get(key) == null && record.topic().equals(temperaturesTopic)) {
                        windowSums_temperatures.put(key, new ArrayList<>());
                    }
                    if(windowsSums_humidity.get(key) == null && record.topic().equals(humiditiesTopic)) {
                        windowsSums_humidity.put(key, new ArrayList<>());
                    }

                    if(record.topic().equals(temperaturesTopic)) {
                        windowSums_temperatures.get(key).add(value);
                    } else if(record.topic().equals(humiditiesTopic)) {
                        windowsSums_humidity.get(key).add(value);
                    }

                    if(windowsSums_humidity.get(key) == null || windowSums_temperatures.get(key) == null) {
                        continue; //if one is empty than skip the rest of the loop, we need both to be filled to calculate the average
                    }

                    if (windowSums_temperatures.get(key).size() >= windowSize && windowsSums_humidity.get(key).size() >= windowSize) {

                        while(windowSums_temperatures.get(key).size()> windowSize)
                            windowSums_temperatures.get(key).remove(0);
                        while(windowsSums_humidity.get(key).size()> windowSize)
                            windowsSums_humidity.get(key).remove(0);

                        final int sum = windowSums_temperatures.get(key).stream().mapToInt(Integer::intValue).sum();
                        final double average_temperatures = (double) sum / windowSize;
                        final int sum2 = windowsSums_humidity.get(key).stream().mapToInt(Integer::intValue).sum();
                        final double average_humidities = (double) sum2 / windowSize;
                        System.out.println("[MONITOR] Average temperature for " + key + ": " + average_temperatures + ", Average humidity for " + key + ": " + average_humidities);

                        if (average_temperatures > temperatureThreshold && average_humidities < humidityThreshold) {
                            producer.send(new ProducerRecord<>(outputTopic, key, "Alert temperature and humidity out of control"));
                            System.out.println("[MONITOR] Sent alert for " + key + ": " + average_temperatures + " " + average_humidities);
                        }

                        windowSums_temperatures.get(key).remove(0);
                        windowsSums_humidity.get(key).remove(0);
                    }
                }
            }
        }
    }

    private static class Reactor {
        private final String serverAddr;
        private final String consumerGroupId;

        private static final String inputTopic = "alerts";
        private static final String temporaryTopic = "temporaryAlerts";

        private static final String outputTopic = "processedAlerts";

        public Reactor(String serverAddr, String consumerGroupId) {
            this.serverAddr = serverAddr;
            this.consumerGroupId = consumerGroupId;
        }

        public void execute() {
            // Consumer
            final Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

            KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(Arrays.asList(inputTopic, temporaryTopic));

            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

            final KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps);

            while (true) {
                final ConsumerRecords<String, String> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
                for(ConsumerRecord<String, String> record : records) {
                    final String key = record.key();
                    final String value = record.value();
                    System.out.println("[REACTOR] Received partition:" + record.partition() + " topic:" + record.topic() + " key: " + key + " value: " + value);
                    if(record.topic().equals(inputTopic)) {
                        System.out.println("[REACTOR] Executing reaction1 for offstet: " + record.offset() + " topic: " + record.topic());
                        reaction1(key, value);
                        producer.send(new ProducerRecord<>(temporaryTopic, key, value));
                        producer.flush();
                        consumer.commitSync();
                    }
                    else if(record.topic().equals(temporaryTopic)){
                        System.out.println("[REACTOR] Executing reaction2 for offstet: " + record.offset() + " topic: " + record.topic());
                        reaction2(key, value);
                        producer.send(new ProducerRecord<>(outputTopic, key, value));
                        System.out.println("[REACTOR] Sent to topic: " + outputTopic + " key: " + key + " value: " + value);
                        producer.flush();
                        consumer.commitSync();
                    }
                }
            }
        }
    }
}
