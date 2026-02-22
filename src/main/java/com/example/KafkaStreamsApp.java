package com.example;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import ksql.product;
import ksql.purchase;

import java.time.Duration;
import java.util.Properties;
import java.util.HashMap;
import java.util.Map;

public class KafkaStreamsApp {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "kafka-streams-alert-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.Long().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, SpecificAvroSerde.class);
        props.put("schema.registry.url", "http://localhost:8081");

        final Map<String, String> serdeConfig = new HashMap<>();
        serdeConfig.put("schema.registry.url", "http://localhost:8081");

        final SpecificAvroSerde<product> productSerde = new SpecificAvroSerde<>();
        productSerde.configure(serdeConfig, false);

        final SpecificAvroSerde<purchase> purchaseSerde = new SpecificAvroSerde<>();
        purchaseSerde.configure(serdeConfig, false);

        StreamsBuilder builder = new StreamsBuilder();

        // Поток покупок
        KStream<Long, purchase> purchaseStream = builder.stream(
            "purchase",
            Consumed.with(Serdes.Long(), purchaseSerde)
        );

        // Таблица продуктов
        KTable<Long, product> productTable = builder.table(
            "product",
            Consumed.with(Serdes.Long(), productSerde)
        );

        // Джойн и вычисление суммы
        KStream<Long, Double> revenueStream = purchaseStream
            .join(
                productTable,
                (purchase, product) -> purchase.getQuantity() * product.getPrice(),
                Joined.with(Serdes.Long(), purchaseSerde, productSerde)
            );

        // Агрегация по минутам
        revenueStream
            .groupByKey()
            .windowedBy(TimeWindows.of(Duration.ofMinutes(1)).grace(Duration.ofSeconds(0)))
            .aggregate(
                () -> 0.0,
                (key, value, aggregate) -> aggregate + value,
                Materialized.with(Serdes.Long(), Serdes.Double())
            )
            .toStream()
            .filter((windowedKey, total) -> {
                if (total > 3000) {
                    System.out.println(">>> CONDITION MET: " + windowedKey.key() + " = " + total);
                    return true;
                }
                return false;
            })
            .map((windowedKey, total) -> {
                String alertMessage = String.format(
                    "ALERT: Product %d earned %.2f in last minute (window start: %d)",
                    windowedKey.key(), 
                    total,
                    windowedKey.window().start()
                );
                System.out.println(">>> SENDING: " + alertMessage);
                return KeyValue.pair(windowedKey.key().toString(), alertMessage);
            })
            .to("alerts", Produced.with(Serdes.String(), Serdes.String()));

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

        System.out.println(">>> SENDING TEST ALERT");
        streams.toString(); 

// Создаем тестовое сообщение напрямую через producer
Properties producerProps = new Properties();
producerProps.put("bootstrap.servers", "localhost:9092");
producerProps.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
producerProps.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

org.apache.kafka.clients.producer.KafkaProducer<String, String> testProducer = 
    new org.apache.kafka.clients.producer.KafkaProducer<>(producerProps);

testProducer.send(new org.apache.kafka.clients.producer.ProducerRecord<>("alerts", "test-key", "TEST ALERT - " + new java.util.Date()));
testProducer.flush();
testProducer.close();

System.out.println(">>> TEST ALERT SENT");

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }
}