package com.vv.personal.twm.portfolio.warehouse.bank;

import com.vv.personal.twm.artifactory.generated.bank.BankProto;
import java.util.Optional;
import org.apache.commons.lang3.tuple.Pair;

/**
 * @author Vivek
 * @since 2026-12-19
 */
public interface BankWarehouse {

  void addBank(BankProto.Bank bank);

  Optional<BankProto.Bank> getBank(String id);

  Optional<Pair<Double, Double>> getBankMinMaxBalance(String id);

  Optional<BankProto.BankList> getBanksForCountryCode(BankProto.CountryCode countryCode);

  void clear();
}
