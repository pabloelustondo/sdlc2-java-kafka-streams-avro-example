package com.pabloelustondo.sdlc2.kafka.streams.topology;

import com.example.bian.BIAN_ACCOUNT;
import com.example.bian.BIAN_BALANCE;
import com.example.bian.enriched.ENRICHED_ACCOUNT_BALANCE;
import com.pabloelustondo.sdlc2.kafka.streams.config.TopicNames;
import com.pabloelustondo.sdlc2.kafka.streams.mapper.AccountBalanceMapper;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Produced;

public class AccountBalanceTopology {

    private static final String SCHEMA_REGISTRY_URL_CONFIG = "schema.registry.url";

    public Topology buildTopology(String schemaRegistryUrl) {
        StreamsBuilder builder = new StreamsBuilder();

        SpecificAvroSerde<BIAN_ACCOUNT> accountSerde = avroSerde(schemaRegistryUrl);
        SpecificAvroSerde<BIAN_BALANCE> balanceSerde = avroSerde(schemaRegistryUrl);
        SpecificAvroSerde<ENRICHED_ACCOUNT_BALANCE> enrichedSerde = avroSerde(schemaRegistryUrl);

        KTable<String, BIAN_ACCOUNT> accounts = builder.table(
                TopicNames.INPUT_ACCOUNT,
                Consumed.with(Serdes.String(), accountSerde)
        );

        KTable<String, BIAN_BALANCE> balances = builder.table(
                TopicNames.INPUT_ACCOUNT_BALANCE,
                Consumed.with(Serdes.String(), balanceSerde)
        );

        KTable<String, ENRICHED_ACCOUNT_BALANCE> enriched = accounts.join(
                balances,
                AccountBalanceMapper::toEnriched
        );

        enriched.toStream().to(
                TopicNames.OUTPUT_ACCOUNT_BALANCE_ENRICHED,
                Produced.with(Serdes.String(), enrichedSerde)
        );

        return builder.build();
    }

    private static <T extends org.apache.avro.specific.SpecificRecord> SpecificAvroSerde<T> avroSerde(String schemaRegistryUrl) {
        SpecificAvroSerde<T> serde = new SpecificAvroSerde<>();
        Map<String, String> config = new HashMap<>();
        config.put(SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        serde.configure(config, false);
        return serde;
    }
}
