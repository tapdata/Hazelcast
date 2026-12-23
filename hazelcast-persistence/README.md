# hazelcast imdg persistence

本项目为 hazelcast imdg 提供了外存支持, 目前支持的结构有:
1. IMap
2. RingBuffer

目前支持的存储引擎有:
1. RocksDB
2. MongoDB

支持 TTL, 对于 ringBuffer, 支持按照 timestamp 定位 sequence

## MongoDB 缓存升级与回滚

MongoDB IMap 沿用字符串 `imap` 和原有键格式。指定集合时，调用方必须为每个逻辑缓存分配独立的物理集合，并在重启和回滚后复用映射。不同逻辑名称指向同一集合时，底层无法区分所有者。关闭成员只释放连接，显式清理仍会删除对应集合的数据。

1. 按实例、数据库和集合盘点所有写入端，确认源端可完整重建并保留增量位点。旧共享集合不含归属信息，已被覆盖的数据无法单靠旧集合还原。无法重建时暂停迁移。
2. 暂停下游和全部旧写入端，记录原映射并保留旧集合。不要对共享集合执行重置。升级管理端和引擎后，为每个已停止的缓存分配独立外存，记录新映射。
3. 从源端全量重建并追平增量，关闭回源后重启，逐键核对数量、字段值、同名键归属和增量位点。整组验证通过后再恢复下游。
4. 回滚时先暂停下游并停止写入，保留新映射和位点，仅回退程序。旧引擎仍可能在关闭时清理外存，需在停机前后核对数据，必要时从源端重建。不要切回已过期的原共享集合。

## 示例代码
```
1. 最简单使用, 设置 RocksDB 引擎
Config c = new Config();
PersistenceStorage persistenceStorage = PersistenceStorage.getInstance();
persistenceStorage.setStorageMode(StorageMode.RocksDB);
persistenceStorage.initHZConfig(c);

HazelcastInstance hz = Hazelcast.newHazelcastInstance(c);

2. 最简单使用, 设置 MongoDB 引擎
Config c = new Config();
PersistenceStorage persistenceStorage = PersistenceStorage.getInstance();
persistenceStorage.setStorageMode(StorageMode.MongoDB);
persistenceStorage.initHZConfig(c);

HazelcastInstance hz = Hazelcast.newHazelcastInstance(c);

3. 设置 TTL
Config c = new Config();
PersistenceStorage persistenceStorage = PersistenceStorage.getInstance();
persistenceStorage.setStorageMode(StorageMode.MongoDB);
persistenceStorage.initHZConfig(c);

HazelcastInstance hz = Hazelcast.newHazelcastInstance(c);

Ringbuffer<Document> rb = hz.getRingbuffer("ringBufferCache");
persistenceStorage.setRingBufferTTL(rb, 5); // TTL 为 5s


3. 完整接口为:
Config c = new Config();
PersistenceStorage persistenceStorage = PersistenceStorage.getInstance();
persistenceStorage
    .setStorageMode(StorageMode.MongoDB) // 设置存储引擎, 支持 MongoDB, RocksDB, Mem
    .setDB("cache") // 在存储引擎为 MongoDB 时有效, 设置数据库
    .setCollection("collection") // 在存储引擎为 MongoDB 时有效, 设置数据集合
    .setMongoUri("mongodb://127.0.0.1") // 在存储引擎为 MongoDB 时有效, 设置 mongodb uri
    .setInMemSize(1000) // 设置内存 buffer size
    .setRocksDBPath("./rocksdb-data/"); // 在存储引擎为 RocksDB 时有效, 设置 dbPath
// 其中每个设置, 可以针对 imap 与 ringbuffer 单独设置
persistenceStorage.initHZConfig(c);
HazelcastInstance hz = Hazelcast.newHazelcastInstance(c);

Ringbuffer<Document> rb = hz.getRingbuffer("ringBufferCache");
persistenceStorage.setRingBufferTTL(rb, 5); // TTL 为 5s

long sequence = persistenceStorage.findSequence(Ringbuffer<Document> rb, long timestamp); // 查找 seq
```

## 注意
由于 hazelcast ringBuffer 相关 Store 接口不完善, 实际上不具备可用性, 为保证外存可用, 对 hazelcast 的相关接口做了简单修改

本项目不支持原生 hazelcast, 请使用本项目附带的 hazelcast 进行编译

已经上传 coding 私有仓库, 地址为:
```
<dependency>
<groupId>com.hazelcast</groupId>
<artifactId>hazelcast</artifactId>
<version>5.1-BETA-1-SNAPSHOT</version>
</dependency>
```
=======

## 上传该项目
```shell
cd hazelcast-persistence
mvn clean deploy
```
