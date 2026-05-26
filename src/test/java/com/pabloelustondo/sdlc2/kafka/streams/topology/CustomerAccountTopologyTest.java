package com.pabloelustondo.sdlc2.kafka.streams.topology;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.bian.AccountType;
import com.example.bian.BIAN_ACCOUNT;
import com.example.bian.BIAN_CUSTOMER;
import com.example.bian.enriched.CustomerAccount;
import com.example.bian.enriched.ENRICHED_CUSTOMER_ACCOUNT;
import com.pabloelustondo.sdlc2.kafka.streams.config.TopicNames;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.Test;

class CustomerAccountTopologyTest {

    private static final String SCHEMA_REGISTRY_URL = "mock://customer-account-topology-test";

    @Test
    void shouldProduceEnrichedCustomerWithMultipleAccounts() {
        try (TestContext ctx = new TestContext()) {
            ctx.customerInput.pipeInput("CUST-001", customer("CUST-001", "Jane", "Doe", "jane.doe@example.com"));
            ctx.accountInput.pipeInput("ACC-1001", account("ACC-1001", "CUST-001", AccountType.CHECKING, "CAD", "2021-03-15"));
            ctx.accountInput.pipeInput("ACC-1002", account("ACC-1002", "CUST-001", AccountType.SAVINGS, "CAD", "2022-06-01"));

            TestRecord<String, ENRICHED_CUSTOMER_ACCOUNT> latest = latestRecordForKey(ctx.output, "CUST-001");

            assertThat(String.valueOf(latest.key())).isEqualTo("CUST-001");
            assertThat(String.valueOf(latest.value().getCustomerId())).isEqualTo("CUST-001");
            assertThat(String.valueOf(latest.value().getFirstName())).isEqualTo("Jane");
            assertThat(String.valueOf(latest.value().getLastName())).isEqualTo("Doe");
            assertThat(String.valueOf(latest.value().getEmail())).isEqualTo("jane.doe@example.com");

            List<CustomerAccount> accounts = latest.value().getAccounts();
            assertThat(accounts).hasSize(2);
            assertThat(accounts.stream().map(a -> String.valueOf(a.getAccountId())).collect(Collectors.toList()))
                    .containsExactly("ACC-1001", "ACC-1002");
        }
    }

    @Test
    void shouldPropagateAccountUpdatesWithoutDuplicates() {
        try (TestContext ctx = new TestContext()) {
            ctx.customerInput.pipeInput("CUST-001", customer("CUST-001", "Jane", "Doe", "jane.doe@example.com"));
            ctx.accountInput.pipeInput("ACC-1001", account("ACC-1001", "CUST-001", AccountType.CHECKING, "CAD", "2021-03-15"));

            TestRecord<String, ENRICHED_CUSTOMER_ACCOUNT> first = latestRecordForKey(ctx.output, "CUST-001");
            assertThat(first.value().getAccounts()).hasSize(1);
            assertThat(first.value().getAccounts().get(0).getAccountType().name()).isEqualTo("CHECKING");

            ctx.accountInput.pipeInput(
                    "ACC-1001",
                    account("ACC-1001", "CUST-001", AccountType.SAVINGS, "CAD", "2021-03-15"),
                    Instant.parse("2026-05-26T10:31:00Z")
            );

            TestRecord<String, ENRICHED_CUSTOMER_ACCOUNT> updated = latestRecordForKey(ctx.output, "CUST-001");
            assertThat(updated.value().getAccounts()).hasSize(1);
            assertThat(String.valueOf(updated.value().getAccounts().get(0).getAccountId())).isEqualTo("ACC-1001");
            assertThat(updated.value().getAccounts().get(0).getAccountType().name()).isEqualTo("SAVINGS");
        }
    }

    @Test
    void shouldEmitWhenCustomerArrivesAfterAccounts() {
        try (TestContext ctx = new TestContext()) {
            ctx.accountInput.pipeInput("ACC-1001", account("ACC-1001", "CUST-001", AccountType.CHECKING, "CAD", "2021-03-15"));
            ctx.accountInput.pipeInput("ACC-1002", account("ACC-1002", "CUST-001", AccountType.SAVINGS, "CAD", "2022-06-01"));

            assertThat(ctx.output.isEmpty()).isTrue();

            ctx.customerInput.pipeInput("CUST-001", customer("CUST-001", "Jane", "Doe", "jane.doe@example.com"));

            TestRecord<String, ENRICHED_CUSTOMER_ACCOUNT> latest = latestRecordForKey(ctx.output, "CUST-001");
            assertThat(String.valueOf(latest.key())).isEqualTo("CUST-001");
            assertThat(latest.value().getAccounts()).hasSize(2);
        }
    }

    private static BIAN_CUSTOMER customer(String customerId, String firstName, String lastName, String email) {
        return BIAN_CUSTOMER.newBuilder()
                .setCustomerId(customerId)
                .setFirstName(firstName)
                .setLastName(lastName)
                .setEmail(email)
                .build();
    }

    private static BIAN_ACCOUNT account(String accountId, String customerId, AccountType accountType, String currency, String openedDate) {
        return BIAN_ACCOUNT.newBuilder()
                .setAccountId(accountId)
                .setCustomerId(customerId)
                .setAccountType(accountType)
                .setCurrency(currency)
                .setOpenedDate(openedDate)
                .build();
    }

    private static TestRecord<String, ENRICHED_CUSTOMER_ACCOUNT> latestRecordForKey(
            TestOutputTopic<String, ENRICHED_CUSTOMER_ACCOUNT> output,
            String customerId
    ) {
        List<TestRecord<String, ENRICHED_CUSTOMER_ACCOUNT>> records = output.readRecordsToList();

        TestRecord<String, ENRICHED_CUSTOMER_ACCOUNT> latest = null;
        for (TestRecord<String, ENRICHED_CUSTOMER_ACCOUNT> record : records) {
            if (customerId.equals(String.valueOf(record.key()))) {
                latest = record;
            }
        }

        assertThat(latest)
                .as("Expected at least one output record for customer %s", customerId)
                .isNotNull();

        return latest;
    }

    private static <T extends org.apache.avro.specific.SpecificRecord> SpecificAvroSerde<T> avroSerde() {
        SpecificAvroSerde<T> serde = new SpecificAvroSerde<>();
        serde.configure(Map.of("schema.registry.url", SCHEMA_REGISTRY_URL), false);
        return serde;
    }

    private static final class TestContext implements AutoCloseable {
        private final TopologyTestDriver driver;
        private final TestInputTopic<String, BIAN_CUSTOMER> customerInput;
        private final TestInputTopic<String, BIAN_ACCOUNT> accountInput;
        private final TestOutputTopic<String, ENRICHED_CUSTOMER_ACCOUNT> output;

        private TestContext() {
            Topology topology = new CustomerAccountTopology().buildTopology(SCHEMA_REGISTRY_URL);
            Properties props = new Properties();
            props.put(StreamsConfig.APPLICATION_ID_CONFIG, "customer-account-topology-test");
            props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");

            SpecificAvroSerde<BIAN_CUSTOMER> customerSerde = avroSerde();
            SpecificAvroSerde<BIAN_ACCOUNT> accountSerde = avroSerde();
            SpecificAvroSerde<ENRICHED_CUSTOMER_ACCOUNT> outputSerde = avroSerde();

            this.driver = new TopologyTestDriver(topology, props);
            this.customerInput = driver.createInputTopic(
                    TopicNames.INPUT_CUSTOMER,
                    Serdes.String().serializer(),
                    customerSerde.serializer()
            );
            this.accountInput = driver.createInputTopic(
                    TopicNames.INPUT_ACCOUNT,
                    Serdes.String().serializer(),
                    accountSerde.serializer()
            );
            this.output = driver.createOutputTopic(
                    TopicNames.OUTPUT_CUSTOMER_ACCOUNT_ENRICHED,
                    Serdes.String().deserializer(),
                    outputSerde.deserializer()
            );
        }

        @Override
        public void close() {
            driver.close();
        }
    }
}
