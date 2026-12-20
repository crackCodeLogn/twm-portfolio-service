package com.vv.personal.twm.portfolio.service;

import com.vv.personal.twm.artifactory.generated.bank.BankProto;
import com.vv.personal.twm.artifactory.generated.deposit.FixedDepositProto;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.TreeMap;
import org.apache.commons.lang3.tuple.Pair;

/**
 * @author Vivek
 * @since 2025-03-22
 */
public interface CompleteBankDataService {

  void load();

  void clear();

  OptionalDouble getNetBankAccountBalanceForCurrency(BankProto.CurrencyCode ccy);

  OptionalDouble getOtherNetBalanceForCurrency(BankProto.CurrencyCode ccy);

  FixedDepositProto.FixedDepositList getGicExpiries(BankProto.CurrencyCode currency);

  // todo - look into adding ccy as input
  TreeMap<Integer, Double> getCumulativeDateAmountGicMap();

  Optional<Pair<BankProto.BankList, BankProto.BankAccounts>> getAllBankAndAccounts(
      BankProto.CurrencyCode ccy);

  Optional<Pair<BankProto.BankList, BankProto.BankAccounts>> getEmergencyFund(
      BankProto.CurrencyCode ccy);
}
