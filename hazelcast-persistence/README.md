# hazelcast imdg persistence

本项目为 hazelcast imdg 提供了外存支持, 目前支持的结构有:
1. IMap
2. RingBuffer

目前支持的存储引擎有:
1. RocksDB
2. MongoDB

支持 TTL, 对于 ringBuffer, 支持按照 timestamp 定位 sequence

## 共用 MongoDB 集合的 IMap 升级

固定集合中的新记录用 `imap: {name: "<逻辑缓存名>"}` 隔离。同一物理集合内，各缓存必须使用不同且稳定的逻辑名称。独占集合仍使用原字符串标识，不能将固定集合指向其他缓存的独占集合，独占集合清理时会删表。

旧共享记录的 `imap` 只包含集合名，无法判断所属缓存。新版本保留这些记录，不会读取或清理它们。直接升级会造成冷读未命中。请按以下步骤切换。

1. 按 MongoDB 实例、数据库和集合列出全部关联缓存，包括默认外存。确认源数据可完整重建，记录增量位点。无法重建时暂停升级。
2. 暂停下游消费和同集合的所有旧写入端，保留原集合及旧配置。不要混跑新旧写入端。
3. 全部节点升级后，使用新的空集合，逐个缓存从源端全量重建并追平增量。关闭回源，重启后逐键核对记录数和字段值，尤其检查不同缓存的同名键，再恢复下游。
4. 如需回滚，停止新任务并切回旧版本和原集合，从记录的位点补齐增量并核对数据。旧版本仍存在误清理风险，避免在共享集合上重置或删除单个缓存。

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
