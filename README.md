# 📈 Tandem Workflow Manager - Portfolio Service

### 📌 Overview

This service acts as the **orchestrator** for managing personal portfolio in a local setup.
Connects to various upstreams to pull data from.

## 🛠️ Tech Stack

![Java](https://img.shields.io/badge/Java-25-blue?style=for-the-badge&logo=openjdk)  
![CockroachDB](https://img.shields.io/badge/Database-CockroachDB-green?style=for-the-badge)  
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4-brightgreen?style=for-the-badge&logo=spring)  
![Feign Client](https://img.shields.io/badge/Feign%20Client-REST-red?style=for-the-badge)  
![Eureka](https://img.shields.io/badge/Eureka%20Client-Service%20Discovery-blueviolet?style=for-the-badge)  
![Protobuf](https://img.shields.io/badge/Protobuf-Protocol%20Buffers-red?style=for-the-badge)  
![Guava](https://img.shields.io/badge/Guava-Google%20Library-yellow?style=for-the-badge)  
![Gson](https://img.shields.io/badge/Gson-JSON%20Parsing-lightgrey?style=for-the-badge)  
![OpenCsv](https://img.shields.io/badge/Opencsv-CSV%20Parsing-darkgreen?style=for-the-badge)  
![Apache Commons Lang3](https://img.shields.io/badge/Apache%20Commons%20Lang3-Utilities-orange?style=for-the-badge)  
![Lombok](https://img.shields.io/badge/Lombok-Reduces%20Boilerplate-red?style=for-the-badge)

## 📚 Personal Libraries

- 🏗️ **[twm-artifactory](https://github.com/crackCodeLogn/twm-artifactory/)**  
  *Centralized repository for source and compiled Protocol Buffers (Protobufs) used across TWM projects.*

- 🔗 **[twm-ping-client](https://github.com/crackCodeLogn/twm-ping-client/)**  
  *A lightweight library providing Eureka-based heartbeat (ping) functionality for service discovery.*

## 🧪 Test Libraries

![Mockito](https://img.shields.io/badge/Mockito-Mocking-blue?style=for-the-badge&logo=java)  
![JUnit](https://img.shields.io/badge/JUnit-Testing-red?style=for-the-badge&logo=java)  
![AssertJ](https://img.shields.io/badge/AssertJ-Fluent%20Assertions-orange?style=for-the-badge)  
![Spring Boot Test](https://img.shields.io/badge/Spring%20Boot%20Test-Integration-brightgreen?style=for-the-badge&logo=spring)

### 📌 Special Provisions

#### #SPECIAL-PROVISION-101

<i>Effective: 2026-12-24</i>

1. Patching hard-coded imnts due to BEP-UN.TO and BEPC.TO merger into BEP.TO
2. 1:1 shares were provided in the conversion from BEP-UN.TO → BEP.TO
3. I had no BEPC.TO shares, and last date for BEP-UN.TO and first date for BEP.TO ~ <b>20261224</b>
4. Thus, to keep strat simple for me, have done a full refresh of databases to switch from BEP-UN.TO → BEP.TO
5. However, ancient data unavailable for BEP.TO, thus pulling old from BEP-UN.TO and rebranding it to BEP.TO in local

##### References:

1. https://bep.brookfield.com/press-releases/bep/brookfield-renewable-announces-intention-simplify-corporate-structure
2. https://bep.brookfield.com/press-releases/bep/brookfield-renewable-provides-update-simplification-and-declares-quarterly
