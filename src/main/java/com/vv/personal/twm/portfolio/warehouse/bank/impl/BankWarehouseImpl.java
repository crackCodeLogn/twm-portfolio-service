package com.vv.personal.twm.portfolio.warehouse.bank.impl;

import com.vv.personal.twm.artifactory.generated.bank.BankProto;
import com.vv.personal.twm.portfolio.model.bank.BankIdEnum;
import com.vv.personal.twm.portfolio.warehouse.bank.BankWarehouse;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.commons.lang3.tuple.Pair;
import org.springframework.stereotype.Component;

/**
 * Migrate ccy to ccd, mapping to be done by the invoking methods, not this one.
 *
 * @author Vivek
 * @since 2026-12-19
 */
@Getter
@Component
public class BankWarehouseImpl implements BankWarehouse {

  private final Map<Pair<BankIdEnum, String>, BankProto.Bank>
      bankMap; // hold <bank id type, id> x bank proto
  private final Map<BankProto.CountryCode, Set<Pair<BankIdEnum, String>>>
      ccdBankKeyMap; // hold country-code x set of <bank id type, id>

  public BankWarehouseImpl() {
    this.bankMap = new ConcurrentHashMap<>();
    this.ccdBankKeyMap = new ConcurrentHashMap<>();
  }

  @Override
  public void addBank(BankProto.Bank bank) {
    List<Pair<BankIdEnum, String>> keys =
        Arrays.stream(BankIdEnum.values())
            .map(v -> Pair.of(v, chooseIdGetter(v).apply(bank)))
            .toList();
    BankProto.CountryCode ccd = bank.getCcd();

    for (Pair<BankIdEnum, String> key : keys) {
      BankProto.Bank oldBank = bankMap.get(key);
      if (oldBank != null) {
        BankProto.CountryCode oldCcy = oldBank.getCcd();
        ccdBankKeyMap.get(oldCcy).remove(key);
        if (ccdBankKeyMap.get(oldCcy).isEmpty()) ccdBankKeyMap.remove(oldCcy);
      }
      bankMap.put(key, bank);
      ccdBankKeyMap.compute(ccd, (_, v) -> v == null ? new HashSet<>() : v).add(key);
    }
  }

  @Override
  public Optional<BankProto.Bank> getBank(String id) {
    List<Pair<BankIdEnum, String>> keys =
        Arrays.stream(BankIdEnum.values()).map(v -> Pair.of(v, id)).toList();

    for (Pair<BankIdEnum, String> key : keys)
      if (bankMap.containsKey(key)) return Optional.of(bankMap.get(key));

    return Optional.empty();
  }

  @Override
  public Optional<Pair<Double, Double>> getBankMinMaxBalance(String id) {
    return getBank(id).map(bank -> Pair.of(bank.getMinBalance(), bank.getMaxBalance()));
  }

  @Override
  public Optional<BankProto.BankList> getBanksForCountryCode(BankProto.CountryCode ccd) {
    if (!ccdBankKeyMap.containsKey(ccd)) return Optional.empty();

    // using a set instead of list as the values in map contains a bank 2 times - ext id and ifsc
    Set<BankProto.Bank> banks =
        ccdBankKeyMap.get(ccd).stream().map(bankMap::get).collect(Collectors.toSet());
    if (banks.isEmpty()) return Optional.empty();

    return Optional.of(BankProto.BankList.newBuilder().addAllBanks(banks).build());
  }

  @Override
  public void clear() {
    bankMap.clear();
    ccdBankKeyMap.clear();
  }

  Function<BankProto.Bank, String> chooseIdGetter(BankIdEnum bankIdEnum) {
    if (bankIdEnum == BankIdEnum.EXTERNAL_ID) return BankProto.Bank::getExternalId;
    else if (bankIdEnum == BankIdEnum.IFSC) return BankProto.Bank::getIFSC;
    throw new IllegalStateException(bankIdEnum + " not yet supported");
  }
}
