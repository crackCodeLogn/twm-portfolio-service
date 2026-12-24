package com.vv.personal.twm.portfolio.service.impl;

import static com.vv.personal.twm.portfolio.constants.CurrencyConstants.*;
import static com.vv.personal.twm.portfolio.util.SanitizerUtil.sanitizeDouble;

import com.google.common.collect.Sets;
import com.vv.personal.twm.artifactory.generated.bank.BankProto;
import com.vv.personal.twm.artifactory.generated.data.DataPacketProto;
import com.vv.personal.twm.artifactory.generated.deposit.FixedDepositProto;
import com.vv.personal.twm.portfolio.cache.DateLocalDateCache;
import com.vv.personal.twm.portfolio.model.tracking.ProgressTracker;
import com.vv.personal.twm.portfolio.remote.feign.BankCrdbServiceFeign;
import com.vv.personal.twm.portfolio.remote.feign.CalcServiceFeign;
import com.vv.personal.twm.portfolio.service.CompleteBankDataService;
import com.vv.personal.twm.portfolio.service.ProgressTrackerService;
import com.vv.personal.twm.portfolio.util.CurrencyUtil;
import com.vv.personal.twm.portfolio.warehouse.bank.BankAccountWarehouse;
import com.vv.personal.twm.portfolio.warehouse.bank.BankFixedDepositsWarehouse;
import com.vv.personal.twm.portfolio.warehouse.bank.BankWarehouse;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.TimeUnit;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.time.StopWatch;
import org.apache.commons.lang3.tuple.Pair;
import org.springframework.stereotype.Service;

/**
 * @author Vivek
 * @since 2024-12-26
 */
@Slf4j
@Getter
@Service
@RequiredArgsConstructor
public class CompleteBankDataServiceImpl implements CompleteBankDataService {
  private static final String CLIENT_VIVEK = "vivek-v2";
  private static final BankProto.CurrencyCode CURRENCY_CODE_CAD = BankProto.CurrencyCode.CAD;

  private final BankWarehouse bankWarehouse;
  private final BankAccountWarehouse bankAccountWarehouse;
  private final BankFixedDepositsWarehouse bankFixedDepositsWarehouse;
  private final BankCrdbServiceFeign bankCrdbServiceFeign;
  private final CalcServiceFeign calcServiceFeign;
  private final DateLocalDateCache dateLocalDateCache;
  private final ProgressTrackerService progressTrackerService;
  private final Map<FixedDepositProto.AccountType, TreeMap<Integer, Double>>
      accountTypeDateAmountGicMap = new HashMap<>();
  private final TreeMap<Integer, Double> combinedDateAmountGicMap = new TreeMap<>();
  private final TreeMap<Integer, Double> cumulativeDateAmountGicMap = new TreeMap<>();

  /** CAD only for now */
  @Override
  public void load() {
    log.info("Initiating complete bank data load");
    StopWatch stopWatch = StopWatch.createStarted();

    // banks
    progressTrackerService.publishProgressTracker(CLIENT_VIVEK, ProgressTracker.LOADING_BANK);
    BankProto.BankList cadBanks =
        bankCrdbServiceFeign.getBanks(
            BankProto.FilterBy.CCD.name(), BankProto.CountryCode.CA.name());
    if (cadBanks != null) populateBanks(cadBanks);

    // banks accounts
    progressTrackerService.publishProgressTracker(
        CLIENT_VIVEK, ProgressTracker.LOADING_BANK_POPULATE_ACCOUNTS);
    BankProto.BankAccounts cadBankAccounts =
        bankCrdbServiceFeign.getBankAccounts(
            BankProto.FilterBy.CCY.name(), CURRENCY_CODE_CAD.name());
    if (cadBankAccounts != null) populateBankAccounts(cadBankAccounts);

    // fixed deposits
    progressTrackerService.publishProgressTracker(
        CLIENT_VIVEK, ProgressTracker.LOADING_BANK_POPULATE_DEPOSITS);
    FixedDepositProto.FixedDepositList fixedDepositList =
        bankCrdbServiceFeign.getFixedDeposits(
            FixedDepositProto.FilterBy.CCY.name(), CURRENCY_CODE_CAD.name());
    if (fixedDepositList != null) {
      populateFixedDeposits(fixedDepositList, CURRENCY_CODE_CAD);
      progressTrackerService.publishProgressTracker(
          CLIENT_VIVEK, ProgressTracker.LOADING_BANK_DEPOSITS_MAP);
      calcGicMaps();
    }

    progressTrackerService.publishProgressTracker(CLIENT_VIVEK, ProgressTracker.READY_BANK);
    stopWatch.stop();
    log.info("Complete bank data load finished in {}ms", stopWatch.getTime(TimeUnit.MILLISECONDS));
  }

  @Override
  public void clear() {
    log.warn("Initiating complete bank data clear");
    bankWarehouse.clear();
    bankAccountWarehouse.clear();
    bankFixedDepositsWarehouse.clear();

    accountTypeDateAmountGicMap.clear();
    combinedDateAmountGicMap.clear();
    cumulativeDateAmountGicMap.clear();
    log.info("Completed bank data clearing");
  }

  // todo - write test
  @Override
  public FixedDepositProto.FixedDepositList getGicExpiries(BankProto.CurrencyCode currencyCode) {
    if (currencyCode == BankProto.CurrencyCode.UNRECOGNIZED) {
      log.error("Unrecognized currency code: {}", currencyCode);
      return FixedDepositProto.FixedDepositList.newBuilder().build();
    }

    Optional<FixedDepositProto.FixedDepositList> activeFixedDeposits =
        bankFixedDepositsWarehouse.getActiveFixedDeposits(currencyCode);
    if (activeFixedDeposits.isEmpty()) {
      log.warn("No fixed deposits found for code: {}", currencyCode);
      return FixedDepositProto.FixedDepositList.newBuilder().build();
    }
    List<FixedDepositProto.FixedDeposit> gicList =
        new ArrayList<>(activeFixedDeposits.get().getFixedDepositList());
    gicList.sort(Comparator.comparing(FixedDepositProto.FixedDeposit::getEndDate));
    return FixedDepositProto.FixedDepositList.newBuilder().addAllFixedDeposit(gicList).build();
  }

  @Override
  public Optional<Pair<BankProto.BankList, BankProto.BankAccounts>> getAllBankAndAccounts(
      BankProto.CurrencyCode ccy) {
    BankProto.CountryCode ccd = CurrencyUtil.getCcdForCcy(ccy);

    Optional<BankProto.BankList> banks = bankWarehouse.getBanksForCountryCode(ccd);
    Optional<BankProto.BankAccounts> bankAccounts =
        bankAccountWarehouse.getBankAccountsForCurrency(ccy);

    if (banks.isEmpty() || bankAccounts.isEmpty()) {
      log.error("Either Banks OR Bank Accounts are empty");
      return Optional.empty();
    }

    return Optional.of(Pair.of(banks.get(), bankAccounts.get()));

    /*Map<String, BankProto.Bank> ifscBankMap =
        banks.get().getBanksList().stream()
            .collect(Collectors.toMap(BankProto.Bank::getIFSC, bank -> bank));

    Map<BankProto.Bank, List<BankProto.BankAccount>> map = new HashMap<>();
    banks.get().getBanksList().forEach(bank -> map.put(bank, new ArrayList<>()));

    for (BankProto.BankAccount account : bankAccounts.get().getAccountsList()) {
      BankProto.Bank bank = ifscBankMap.get(account.getBank().getIFSC());
      map.get(bank).add(account);
    }

    return map.entrySet().stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                es -> BankProto.BankAccounts.newBuilder().addAllAccounts(es.getValue()).build()));*/
  }

  @Override
  public Optional<Pair<BankProto.BankList, BankProto.BankAccounts>> getEmergencyFund(
      BankProto.CurrencyCode ccy) {
    Optional<Pair<BankProto.BankList, BankProto.BankAccounts>> allBankAndAccounts =
        getAllBankAndAccounts(ccy);

    if (allBankAndAccounts.isEmpty()) return Optional.empty();

    BankProto.Bank dummyEmergencyFundBank =
        BankProto.Bank.newBuilder().setIFSC("EMERGENCY").build();

    List<BankProto.BankAccount> emergencyBankAccountAndVals =
        allBankAndAccounts.get().getRight().getAccountsList().stream()
            .filter(account ->
                account.getBankAccountTypesList().contains(BankProto.BankAccountType.EMER))
            .map(account ->
                BankProto.BankAccount.newBuilder()
                    .mergeFrom(account)
                    .setBalance(account.getBalance() - account.getMinBalance())
                    .setBank(dummyEmergencyFundBank)
                    .build())
            .toList();

    return Optional.of(
        Pair.of(
            BankProto.BankList.newBuilder().addBanks(dummyEmergencyFundBank).build(),
            BankProto.BankAccounts.newBuilder()
                .addAllAccounts(emergencyBankAccountAndVals)
                .build()));
  }

  @Override
  public OptionalDouble getNetBankAccountBalanceForCurrency(BankProto.CurrencyCode currencyCode) {
    return bankAccountWarehouse.getNetBankAccountBalanceForCurrency(
        currencyCode,
        Sets.newHashSet(
            BankProto.BankAccountType.GIC,
            BankProto.BankAccountType.MKT,
            BankProto.BankAccountType.CASH_R),
        false); // get all bank accounts sans GIC and sans MKT type
  }

  @Override
  public OptionalDouble getOtherNetBalanceForCurrency(BankProto.CurrencyCode currencyCode) {
    return bankAccountWarehouse.getNetBankAccountBalanceForCurrency(
        currencyCode,
        Sets.newHashSet(BankProto.BankAccountType.CASH_R),
        true); // get all bank accounts with CASH_R type
  }

  // todo - write test
  void populateBanks(BankProto.BankList cadBanks) {
    cadBanks.getBanksList().forEach(bankWarehouse::addBank);
  }

  // todo - write test
  void populateBankAccounts(BankProto.BankAccounts cadBankAccounts) {
    cadBankAccounts.getAccountsList().forEach(bankAccountWarehouse::addBankAccount);
  }

  // todo - write test
  void populateFixedDeposits(
      FixedDepositProto.FixedDepositList fixedDepositList, BankProto.CurrencyCode currencyCode) {
    fixedDepositList
        .getFixedDepositList()
        .forEach(deposit -> bankFixedDepositsWarehouse.addFixedDeposit(deposit, currencyCode));
  }

  // todo - write test - too complex, but needs to be done
  void calcGicMaps() {
    Optional<FixedDepositProto.FixedDepositList> allFixedDepositsOptional =
        bankFixedDepositsWarehouse.getAllFixedDeposits();
    if (allFixedDepositsOptional.isEmpty()) {
      log.warn("No fixed deposits found");
      return;
    }
    List<FixedDepositProto.FixedDeposit> allFixedDeposits =
        allFixedDepositsOptional.get().getFixedDepositList().stream()
            .filter(FixedDepositProto.FixedDeposit::getIsFdActive)
            .toList();
    Map<FixedDepositProto.AccountType, List<FixedDepositProto.FixedDeposit>> accountTypeFdListMap =
        new HashMap<>();
    allFixedDeposits.forEach(deposit -> {
      accountTypeFdListMap.computeIfAbsent(deposit.getAccountType(), k -> new ArrayList<>());
      accountTypeFdListMap.get(deposit.getAccountType()).add(deposit);
    });

    accountTypeDateAmountGicMap.clear();
    accountTypeFdListMap.forEach((accountType, fixedDeposits) -> {
      FixedDepositProto.FixedDepositList deposits =
          FixedDepositProto.FixedDepositList.newBuilder().addAllFixedDeposit(fixedDeposits).build();
      accountTypeDateAmountGicMap.computeIfAbsent(accountType, k -> new TreeMap<>());

      // compute map of date and amount for the deposits
      DataPacketProto.DataPacket dataPacket = calcServiceFeign.getFixedDepositAmounts(deposits);
      accountTypeDateAmountGicMap.get(accountType).putAll(dataPacket.getIntDoubleMapMap());
    });

    // fill combined map
    accountTypeDateAmountGicMap
        .values()
        .forEach(map ->
            map.forEach((date, amt) ->
                combinedDateAmountGicMap.compute(date, (k, v) -> sanitizeDouble(v) + amt)));

    // cumulative compute ahead
    List<TreeMap<Integer, Double>> allGicDailyMapList = new ArrayList<>();
    int universalStartDate = Integer.MAX_VALUE, universalEndDate = Integer.MIN_VALUE;

    for (FixedDepositProto.FixedDeposit deposit : allFixedDeposits) {
      DataPacketProto.DataPacket dataPacket = calcServiceFeign.getFixedDepositAmount(deposit);
      TreeMap<Integer, Double> gicDailyMap = new TreeMap<>();
      dataPacket
          .getIntDoubleMapMap()
          .forEach((date, amount) -> {
            gicDailyMap.put(date, amount);
            if (!dateLocalDateCache.contains(date)) dateLocalDateCache.add(date);
          });
      universalStartDate = Math.min(universalStartDate, gicDailyMap.firstKey());
      universalEndDate = Math.max(universalEndDate, gicDailyMap.lastKey());

      gicDailyMap.put(0, 0.0);
      allGicDailyMapList.add(gicDailyMap);
    }
    LocalDate endDate = dateLocalDateCache.get(universalEndDate).get().plusDays(1);

    for (LocalDate date = dateLocalDateCache.get(universalStartDate).get();
        date.isBefore(endDate);
        date = date.plusDays(1)) {
      double dateCumulativeAmount = 0.0;
      for (TreeMap<Integer, Double> gicDailyMap : allGicDailyMapList) {
        dateCumulativeAmount +=
            gicDailyMap.floorEntry(dateLocalDateCache.get(date).getAsInt()).getValue();
      }
      cumulativeDateAmountGicMap.put(dateLocalDateCache.get(date).getAsInt(), dateCumulativeAmount);
    }
  }
}
