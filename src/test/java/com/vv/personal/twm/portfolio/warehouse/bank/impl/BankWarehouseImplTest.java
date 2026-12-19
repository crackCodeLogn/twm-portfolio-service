package com.vv.personal.twm.portfolio.warehouse.bank.impl;

import static org.assertj.core.api.Assertions.assertThat;

import com.vv.personal.twm.artifactory.generated.bank.BankProto;
import com.vv.personal.twm.portfolio.model.bank.BankIdEnum;
import java.util.Optional;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * @author Vivek
 * @since 2026-12-19
 */
class BankWarehouseImplTest {

  private BankWarehouseImpl bankWarehouse;

  @BeforeEach
  void setup() {
    bankWarehouse = new BankWarehouseImpl();
  }

  @Test
  void addBank() {
    assertThat(BankIdEnum.values().length)
        .isEqualTo(2); // ensure that any new bank id enum is handled

    BankProto.Bank testBank =
        BankProto.Bank.newBuilder()
            .setCcd(BankProto.CountryCode.US)
            .setName("test bank x-country")
            .setBankType(BankProto.BankType.PRIVATE)
            .setIFSC("test-bank-x-country-ifsc-test")
            .setExternalId("some-extern-id")
            .build();

    assertThat(bankWarehouse.getBankMap().isEmpty()).isTrue();
    assertThat(bankWarehouse.getCcdBankKeyMap().isEmpty()).isTrue();

    // test add
    bankWarehouse.addBank(testBank);

    assertThat(bankWarehouse.getBankMap().size()).isEqualTo(2);
    assertThat(
            bankWarehouse
                .getBankMap()
                .containsKey(Pair.of(BankIdEnum.IFSC, "test-bank-x-country-ifsc-test")))
        .isTrue();
    assertThat(
            bankWarehouse
                .getBankMap()
                .containsKey(Pair.of(BankIdEnum.EXTERNAL_ID, "some-extern-id")))
        .isTrue();

    assertThat(bankWarehouse.getCcdBankKeyMap().size()).isEqualTo(1);
    assertThat(bankWarehouse.getCcdBankKeyMap().get(BankProto.CountryCode.US).size()).isEqualTo(2);
    assertThat(
            bankWarehouse
                .getCcdBankKeyMap()
                .get(BankProto.CountryCode.US)
                .contains(Pair.of(BankIdEnum.IFSC, "test-bank-x-country-ifsc-test")))
        .isTrue();
    assertThat(
            bankWarehouse
                .getCcdBankKeyMap()
                .get(BankProto.CountryCode.US)
                .contains(Pair.of(BankIdEnum.EXTERNAL_ID, "some-extern-id")))
        .isTrue();

    // simulate the change of ccd
    BankProto.Bank testBankUpdated =
        BankProto.Bank.newBuilder().mergeFrom(testBank).setCcd(BankProto.CountryCode.CA).build();
    bankWarehouse.addBank(testBankUpdated);

    assertThat(bankWarehouse.getBankMap().size()).isEqualTo(2);
    assertThat(bankWarehouse.getCcdBankKeyMap().size()).isEqualTo(1);
    assertThat(bankWarehouse.getCcdBankKeyMap().containsKey(BankProto.CountryCode.CA)).isTrue();
    assertThat(bankWarehouse.getCcdBankKeyMap().containsKey(BankProto.CountryCode.US)).isFalse();

    // add another bank in existing currency
    BankProto.Bank testBank2 =
        BankProto.Bank.newBuilder()
            .setCcd(BankProto.CountryCode.CA)
            .setName("test bank x-country 2")
            .setBankType(BankProto.BankType.PRIVATE)
            .setIFSC("test-bank-x-country-ifsc-test2")
            .setExternalId("some-extern-id2")
            .setMinBalance(4000)
            .setMaxBalance(100000.51)
            .build();
    bankWarehouse.addBank(testBank2);
    assertThat(bankWarehouse.getBankMap().size()).isEqualTo(4);
    assertThat(bankWarehouse.getCcdBankKeyMap().get(BankProto.CountryCode.CA).size()).isEqualTo(4);

    // last simulation, add the same bank again, shouldn't change anything
    bankWarehouse.addBank(testBank2);
    assertThat(bankWarehouse.getBankMap().size()).isEqualTo(4);
    assertThat(bankWarehouse.getCcdBankKeyMap().get(BankProto.CountryCode.CA).size()).isEqualTo(4);
  }

  @Test
  void getBank() {
    BankProto.Bank testBank2 =
        BankProto.Bank.newBuilder()
            .setCcd(BankProto.CountryCode.CA)
            .setName("test bank x-country 2")
            .setBankType(BankProto.BankType.PRIVATE)
            .setIFSC("test-bank-x-country-ifsc-test2")
            .setExternalId("some-extern-id2")
            .setMinBalance(4000)
            .setMaxBalance(100000.51)
            .build();
    bankWarehouse.addBank(testBank2);

    Optional<BankProto.Bank> bank = bankWarehouse.getBank("some-extern-id2");
    assertThat(bank).isPresent();
    assertThat(bank.get().getName()).isEqualTo("test bank x-country 2");

    bank = bankWarehouse.getBank("test-bank-x-country-ifsc-test2");
    assertThat(bank).isPresent();
    assertThat(bank.get().getName()).isEqualTo("test bank x-country 2");

    // bank not present so not found
    bank = bankWarehouse.getBank("test-bank-not-present");
    assertThat(bank.isPresent()).isFalse();
  }

  @Test
  void getBankMinMaxBalance() {
    BankProto.Bank testBank2 =
        BankProto.Bank.newBuilder()
            .setCcd(BankProto.CountryCode.CA)
            .setName("test bank x-country 2")
            .setBankType(BankProto.BankType.PRIVATE)
            .setIFSC("test-bank-x-country-ifsc-test2")
            .setExternalId("some-extern-id2")
            .setMinBalance(4000)
            .setMaxBalance(100000.51)
            .build();
    bankWarehouse.addBank(testBank2);

    Optional<Pair<Double, Double>> bankMinMaxBalance =
        bankWarehouse.getBankMinMaxBalance("some-extern-id2");
    assertThat(bankMinMaxBalance).isPresent();
    assertThat(bankMinMaxBalance.get().getLeft()).isEqualTo(4000);
    assertThat(bankMinMaxBalance.get().getRight()).isEqualTo(100000.51);

    bankMinMaxBalance = bankWarehouse.getBankMinMaxBalance("test-bank-x-country-ifsc-test2");
    assertThat(bankMinMaxBalance).isPresent();
    assertThat(bankMinMaxBalance.get().getLeft()).isEqualTo(4000);
    assertThat(bankMinMaxBalance.get().getRight()).isEqualTo(100000.51);

    // bank not found
    bankMinMaxBalance = bankWarehouse.getBankMinMaxBalance("test-bank_notfound");
    assertThat(bankMinMaxBalance).isEmpty();
  }

  @Test
  void getBanksForCountryCode() {
    BankProto.Bank testBank =
        BankProto.Bank.newBuilder()
            .setCcd(BankProto.CountryCode.US)
            .setName("test bank x-country")
            .setBankType(BankProto.BankType.PRIVATE)
            .setIFSC("test-bank-x-country-ifsc-test")
            .setExternalId("some-extern-id")
            .build();

    BankProto.Bank testBank2 =
        BankProto.Bank.newBuilder()
            .setCcd(BankProto.CountryCode.CA)
            .setName("test bank x-country 2")
            .setBankType(BankProto.BankType.PRIVATE)
            .setIFSC("test-bank-x-country-ifsc-test2")
            .setExternalId("some-extern-id2")
            .setMinBalance(4000)
            .setMaxBalance(100000.51)
            .build();

    bankWarehouse.addBank(testBank);
    bankWarehouse.addBank(testBank2);

    Optional<BankProto.BankList> banksForCountryCode =
        bankWarehouse.getBanksForCountryCode(BankProto.CountryCode.CA);
    assertThat(banksForCountryCode).isPresent();
    assertThat(banksForCountryCode.get().getBanksCount()).isEqualTo(1);
    assertThat(banksForCountryCode.get().getBanks(0).toByteString())
        .isEqualTo(testBank2.toByteString());

    banksForCountryCode = bankWarehouse.getBanksForCountryCode(BankProto.CountryCode.US);
    assertThat(banksForCountryCode).isPresent();
    assertThat(banksForCountryCode.get().getBanksCount()).isEqualTo(1);
    assertThat(banksForCountryCode.get().getBanks(0).toByteString())
        .isEqualTo(testBank.toByteString());

    // change currency and check
    BankProto.Bank tb3 =
        BankProto.Bank.newBuilder().mergeFrom(testBank).setCcd(BankProto.CountryCode.CA).build();
    bankWarehouse.addBank(tb3);
    banksForCountryCode = bankWarehouse.getBanksForCountryCode(BankProto.CountryCode.CA);
    assertThat(banksForCountryCode).isPresent();
    assertThat(banksForCountryCode.get().getBanksCount()).isEqualTo(2);

    // currency based bank not found
    banksForCountryCode = bankWarehouse.getBanksForCountryCode(BankProto.CountryCode.IN);
    assertThat(banksForCountryCode).isEmpty();
  }

  @Test
  void clear() {
    BankProto.Bank testBank =
        BankProto.Bank.newBuilder()
            .setCcd(BankProto.CountryCode.US)
            .setName("test bank x-country")
            .setBankType(BankProto.BankType.PRIVATE)
            .setIFSC("test-bank-x-country-ifsc-test")
            .setExternalId("some-extern-id")
            .build();
    bankWarehouse.addBank(testBank);
    assertThat(bankWarehouse.getBankMap().size()).isEqualTo(2);
    assertThat(bankWarehouse.getCcdBankKeyMap().size()).isEqualTo(1);

    bankWarehouse.clear();
    assertThat(bankWarehouse.getBankMap()).isEmpty();
    assertThat(bankWarehouse.getCcdBankKeyMap()).isEmpty();
  }
}
