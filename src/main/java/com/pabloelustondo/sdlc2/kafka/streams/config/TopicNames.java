package com.pabloelustondo.sdlc2.kafka.streams.config;

public final class TopicNames {

    public static final String INPUT_CUSTOMER = "input.customer";
    public static final String INPUT_ACCOUNT = "input.account";
    public static final String INPUT_ACCOUNT_BALANCE = "input.account.balance";
    public static final String OUTPUT_ACCOUNT_BALANCE_ENRICHED = "account.balance.enriched";
    public static final String OUTPUT_CUSTOMER_ACCOUNT_ENRICHED = "customer.account.enriched";

    private TopicNames() {
    }
}
