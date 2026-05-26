package com.pabloelustondo.sdlc2.kafka.streams.mapper;

import com.example.bian.BIAN_ACCOUNT;
import com.example.bian.BIAN_BALANCE;
import com.example.bian.enriched.AccountBalance;
import com.example.bian.enriched.ENRICHED_ACCOUNT_BALANCE;

public final class AccountBalanceMapper {

    private AccountBalanceMapper() {
    }

    public static ENRICHED_ACCOUNT_BALANCE toEnriched(BIAN_ACCOUNT account, BIAN_BALANCE balance) {
        AccountBalance accountBalance = AccountBalance.newBuilder()
                .setAvailableBalance(balance.getAvailableBalance())
                .setLedgerBalance(balance.getLedgerBalance())
                .setAsOfTimestamp(balance.getAsOfTimestamp())
                .build();

        return ENRICHED_ACCOUNT_BALANCE.newBuilder()
                .setAccountId(account.getAccountId())
                .setCustomerId(account.getCustomerId())
                .setAccountType(com.example.bian.enriched.AccountType.valueOf(account.getAccountType().name()))
                .setCurrency(account.getCurrency())
                .setOpenedDate(account.getOpenedDate())
                .setBalance(accountBalance)
                .build();
    }
}
