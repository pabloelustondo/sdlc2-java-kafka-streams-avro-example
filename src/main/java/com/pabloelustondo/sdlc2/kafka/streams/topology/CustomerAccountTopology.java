package com.pabloelustondo.sdlc2.kafka.streams.topology;

import com.example.bian.BIAN_ACCOUNT;
import com.example.bian.BIAN_CUSTOMER;
import com.example.bian.enriched.ENRICHED_CUSTOMER_ACCOUNT;
import com.example.bian.internal.AggregatedCustomerAccount;
import com.example.bian.internal.CUSTOMER_ACCOUNTS_AGGREGATE;
import com.pabloelustondo.sdlc2.kafka.streams.config.TopicNames;
import com.pabloelustondo.sdlc2.kafka.streams.mapper.CustomerAccountMapper;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KGroupedTable;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;

public class CustomerAccountTopology {

    private static final String SCHEMA_REGISTRY_URL_CONFIG = "schema.registry.url";

    public Topology buildTopology(String schemaRegistryUrl) {
        StreamsBuilder builder = new StreamsBuilder();

        SpecificAvroSerde<BIAN_CUSTOMER> customerSerde = avroSerde(schemaRegistryUrl);
        SpecificAvroSerde<BIAN_ACCOUNT> accountSerde = avroSerde(schemaRegistryUrl);
        SpecificAvroSerde<AggregatedCustomerAccount> aggregatedAccountSerde = avroSerde(schemaRegistryUrl);
        SpecificAvroSerde<CUSTOMER_ACCOUNTS_AGGREGATE> accountsAggregateSerde = avroSerde(schemaRegistryUrl);
        SpecificAvroSerde<ENRICHED_CUSTOMER_ACCOUNT> enrichedSerde = avroSerde(schemaRegistryUrl);

        KTable<String, BIAN_CUSTOMER> customers = builder.table(
                TopicNames.INPUT_CUSTOMER,
                Consumed.with(Serdes.String(), customerSerde)
        );

        KTable<String, BIAN_ACCOUNT> accounts = builder.table(
                TopicNames.INPUT_ACCOUNT,
                Consumed.with(Serdes.String(), accountSerde)
        );

        KGroupedTable<String, AggregatedCustomerAccount> accountsByCustomerGrouped = accounts
                .filter((accountId, account) -> account != null)
                .groupBy(
                        (accountId, account) -> KeyValue.pair(
                                String.valueOf(account.getCustomerId()),
                                CustomerAccountMapper.toAggregatedAccount(account)
                        ),
                        Grouped.with(Serdes.String(), aggregatedAccountSerde)
                );

        KTable<String, CUSTOMER_ACCOUNTS_AGGREGATE> accountsByCustomer = accountsByCustomerGrouped.aggregate(
                CustomerAccountMapper::emptyAggregate,
                CustomerAccountMapper::addOrUpdateAccount,
                CustomerAccountMapper::removeAccount,
                Materialized.with(Serdes.String(), accountsAggregateSerde)
        );

        KTable<String, ENRICHED_CUSTOMER_ACCOUNT> enriched = customers.join(
                accountsByCustomer,
                CustomerAccountMapper::toEnrichedCustomerAccount
        );

        enriched.toStream().to(
                TopicNames.OUTPUT_CUSTOMER_ACCOUNT_ENRICHED,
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
