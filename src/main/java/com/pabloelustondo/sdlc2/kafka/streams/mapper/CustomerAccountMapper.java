package com.pabloelustondo.sdlc2.kafka.streams.mapper;

import com.example.bian.BIAN_ACCOUNT;
import com.example.bian.BIAN_CUSTOMER;
import com.example.bian.enriched.CustomerAccount;
import com.example.bian.enriched.CustomerAccountType;
import com.example.bian.enriched.ENRICHED_CUSTOMER_ACCOUNT;
import com.example.bian.internal.AggregatedCustomerAccount;
import com.example.bian.internal.CUSTOMER_ACCOUNTS_AGGREGATE;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class CustomerAccountMapper {

    private CustomerAccountMapper() {
    }

    public static AggregatedCustomerAccount toAggregatedAccount(BIAN_ACCOUNT account) {
        return AggregatedCustomerAccount.newBuilder()
                .setAccountId(account.getAccountId())
                .setAccountType(account.getAccountType().name())
                .setCurrency(account.getCurrency())
                .setOpenedDate(account.getOpenedDate())
                .build();
    }

    public static CUSTOMER_ACCOUNTS_AGGREGATE emptyAggregate() {
        return CUSTOMER_ACCOUNTS_AGGREGATE.newBuilder()
                .setCustomerId("")
                .setAccounts(List.of())
                .build();
    }

    public static CUSTOMER_ACCOUNTS_AGGREGATE addOrUpdateAccount(
            String customerId,
            AggregatedCustomerAccount account,
            CUSTOMER_ACCOUNTS_AGGREGATE aggregate
    ) {
        TreeMap<String, AggregatedCustomerAccount> accountsById = toSortedMap(aggregate);
        accountsById.put(String.valueOf(account.getAccountId()), account);
        return buildAggregate(customerId, accountsById);
    }

    public static CUSTOMER_ACCOUNTS_AGGREGATE removeAccount(
            String customerId,
            AggregatedCustomerAccount account,
            CUSTOMER_ACCOUNTS_AGGREGATE aggregate
    ) {
        TreeMap<String, AggregatedCustomerAccount> accountsById = toSortedMap(aggregate);
        accountsById.remove(String.valueOf(account.getAccountId()));
        return buildAggregate(customerId, accountsById);
    }

    public static ENRICHED_CUSTOMER_ACCOUNT toEnrichedCustomerAccount(
            BIAN_CUSTOMER customer,
            CUSTOMER_ACCOUNTS_AGGREGATE accountsAggregate
    ) {
        List<CustomerAccount> accounts = new ArrayList<>();

        for (AggregatedCustomerAccount account : accountsAggregate.getAccounts()) {
            accounts.add(
                    CustomerAccount.newBuilder()
                            .setAccountId(account.getAccountId())
                            .setAccountType(CustomerAccountType.valueOf(String.valueOf(account.getAccountType())))
                            .setCurrency(account.getCurrency())
                            .setOpenedDate(account.getOpenedDate())
                            .build()
            );
        }

        return ENRICHED_CUSTOMER_ACCOUNT.newBuilder()
                .setCustomerId(customer.getCustomerId())
                .setFirstName(customer.getFirstName())
                .setLastName(customer.getLastName())
                .setEmail(customer.getEmail())
                .setAccounts(accounts)
                .build();
    }

    private static TreeMap<String, AggregatedCustomerAccount> toSortedMap(CUSTOMER_ACCOUNTS_AGGREGATE aggregate) {
        TreeMap<String, AggregatedCustomerAccount> accountsById = new TreeMap<>();

        if (aggregate == null || aggregate.getAccounts() == null) {
            return accountsById;
        }

        for (AggregatedCustomerAccount account : aggregate.getAccounts()) {
            accountsById.put(String.valueOf(account.getAccountId()), account);
        }

        return accountsById;
    }

    private static CUSTOMER_ACCOUNTS_AGGREGATE buildAggregate(
            String customerId,
            Map<String, AggregatedCustomerAccount> accountsById
    ) {
        return CUSTOMER_ACCOUNTS_AGGREGATE.newBuilder()
                .setCustomerId(customerId)
                .setAccounts(new ArrayList<>(accountsById.values()))
                .build();
    }
}
