package com.pabloelustondo.sdlc2.kafka.streams.topology;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.bian.AccountType;
import com.example.bian.BIAN_ACCOUNT;
import com.example.bian.BIAN_BALANCE;
import com.example.bian.enriched.ENRICHED_ACCOUNT_BALANCE;
import com.pabloelustondo.sdlc2.kafka.streams.config.TopicNames;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import java.time.Instant;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.Test;

class AccountBalanceTopologyTest {

    private static final String SCHEMA_REGISTRY_URL = "mock://account-balance-topology-test";

    @Test
    void shouldJoinAccountAndBalanceForAcc1001() {
        Topology topology = new AccountBalanceTopology().buildTopology(SCHEMA_REGISTRY_URL);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "account-balance-topology-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");

        SpecificAvroSerde<BIAN_ACCOUNT> accountSerde = avroSerde();
        SpecificAvroSerde<BIAN_BALANCE> balanceSerde = avroSerde();
        SpecificAvroSerde<ENRICHED_ACCOUNT_BALANCE> enrichedSerde = avroSerde();

        try (TopologyTestDriver driver = new TopologyTestDriver(topology, props)) {
            TestInputTopic<String, BIAN_ACCOUNT> accountInput = driver.createInputTopic(
                    TopicNames.INPUT_ACCOUNT,
                    Serdes.String().serializer(),
                    accountSerde.serializer()
            );
            TestInputTopic<String, BIAN_BALANCE> balanceInput = driver.createInputTopic(
                    TopicNames.INPUT_ACCOUNT_BALANCE,
                    Serdes.String().serializer(),
                    balanceSerde.serializer()
            );
            TestOutputTopic<String, ENRICHED_ACCOUNT_BALANCE> enrichedOutput = driver.createOutputTopic(
                    TopicNames.OUTPUT_ACCOUNT_BALANCE_ENRICHED,
                    Serdes.String().deserializer(),
                    enrichedSerde.deserializer()
            );

            BIAN_ACCOUNT account = BIAN_ACCOUNT.newBuilder()
                    .setAccountId("ACC-1001")
                    .setCustomerId("CUST-001")
                    .setAccountType(AccountType.CHECKING)
                    .setCurrency("USD")
                    .setOpenedDate("2024-01-05")
                    .build();

            BIAN_BALANCE balance = BIAN_BALANCE.newBuilder()
                    .setAccountId("ACC-1001")
                    .setAvailableBalance(4200.50)
                    .setLedgerBalance(4300.75)
                    .setAsOfTimestamp("2026-05-25T12:30:00Z")
                    .build();

            accountInput.pipeInput("ACC-1001", account, Instant.parse("2026-05-25T12:00:00Z"));
            balanceInput.pipeInput("ACC-1001", balance, Instant.parse("2026-05-25T12:30:00Z"));

            TestRecord<String, ENRICHED_ACCOUNT_BALANCE> record = enrichedOutput.readRecord();

            assertThat(String.valueOf(record.key())).isEqualTo("ACC-1001");
            assertThat(String.valueOf(record.value().getAccountId())).isEqualTo("ACC-1001");
            assertThat(String.valueOf(record.value().getCustomerId())).isEqualTo("CUST-001");
            assertThat(String.valueOf(record.value().getCurrency())).isEqualTo("USD");
            assertThat(record.value().getAccountType().name()).isEqualTo("CHECKING");
            assertThat(record.value().getBalance().getAvailableBalance()).isEqualTo(4200.50);
            assertThat(record.value().getBalance().getLedgerBalance()).isEqualTo(4300.75);
            assertThat(String.valueOf(record.value().getBalance().getAsOfTimestamp())).isEqualTo("2026-05-25T12:30:00Z");
            assertThat(enrichedOutput.isEmpty()).isTrue();
        }
    }

    private static <T extends org.apache.avro.specific.SpecificRecord> SpecificAvroSerde<T> avroSerde() {
        SpecificAvroSerde<T> serde = new SpecificAvroSerde<>();
        serde.configure(Map.of("schema.registry.url", SCHEMA_REGISTRY_URL), false);
        return serde;
    }
}
