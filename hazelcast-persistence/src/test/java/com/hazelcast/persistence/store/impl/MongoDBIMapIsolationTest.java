package com.hazelcast.persistence.store.impl;

import com.hazelcast.persistence.ConstructType;
import com.hazelcast.persistence.config.PersistenceMongoDBConfig;
import com.hazelcast.persistence.resource.impl.MongoDBResource;
import com.mongodb.MongoNamespace;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class MongoDBIMapIsolationTest {
	private static final String COLLECTION = "shared";
	private Document filter;
	private Document replacement;
	private boolean dropped;

	@Test
	@DisplayName("重置只匹配本缓存，重新打开后使用相同的过滤条件")
	void scenario1() {
		MongoDBIMap a = open("A", false);
		MongoDBIMap b = open("B", false);
		a.doClear();
		Document clearA = filter;
		b.doClear();
		Document clearB = filter;
		assertFalse(dropped);
		assertNotEquals(clearA, clearB);
		open("B", false).isEmpty();
		assertEquals(clearB, filter);
	}

	@Test
	@DisplayName("关闭成员只释放资源，不删除共享缓存或独占集合")
	void scenario2() {
		for (boolean exclusive : List.of(true, false)) {
			MongoDBIMap map = open("A", exclusive);
			map.destroy();
			map.destroy();
			assertNull(filter);
			assertFalse(dropped);
		}
	}

	@Test
	@DisplayName("相同业务键的读写与删除在不同缓存之间隔离")
	void scenario3() {
		MongoDBIMap a = open("A", false);
		MongoDBIMap b = open("B", false);
		a.store("same", new Document("v", 1));
		Document writeA = filter;
		assertTrue(replacement.entrySet().containsAll(writeA.entrySet()));
		a.load("same");
		assertEquals(writeA, filter);
		a.delete("same");
		assertEquals(writeA, filter);
		b.store("same", new Document("v", 2));
		assertNotEquals(writeA, filter);
	}

	@Test
	@DisplayName("独占集合沿用原有标识与清理方式")
	void scenario4() {
		MongoDBIMap map = open("A", true);
		map.load("k");
		assertEquals(new Document("imap", COLLECTION).append("key", "k"), filter);
		map.doClear();
		assertTrue(dropped);
	}

	@Test
	@DisplayName("隔离后使用物理集合名作为旧版字符串标识")
	void scenario5() {
		MongoDBIMap map = open(COLLECTION, false);
		map.doClear();
		assertEquals(new Document("imap", "td_cache_" + COLLECTION), filter);
	}

	// Record driver calls without running a MongoDB server in the unit suite.
	private MongoDBIMap open(String name, boolean exclusive) {
		String physical = exclusive ? COLLECTION : "td_cache_" + name;
		MongoDBResource resource = new MongoDBResource() {
			@Override
			public MongoDatabase getMongoDatabase() {
				return proxy(MongoDatabase.class, (p, m, args) -> new Document("version", "7.0.11"));
			}

			@Override
			@SuppressWarnings("unchecked")
			public MongoCollection<Document> getMongoCollection() {
				return proxy(MongoCollection.class, (p, m, args) -> switch (m.getName()) {
					case "getNamespace" -> new MongoNamespace("test", physical);
					case "createIndexes" -> List.of();
					case "drop" -> { dropped = true; yield null; }
					case "deleteMany", "deleteOne", "replaceOne" -> {
						filter = (Document) args[0];
						if ("replaceOne".equals(m.getName())) replacement = (Document) args[1];
						yield null;
					}
					case "find" -> {
						filter = args == null ? null : (Document) args[0];
						yield proxy(FindIterable.class, (it, method, a) -> switch (method.getName()) {
							case "limit" -> it;
							case "first" -> null;
							case "iterator" -> proxy(MongoCursor.class, (c, op, x) -> false);
							default -> throw new AssertionError(method);
						});
					}
					default -> throw new AssertionError(m);
				});
			}

			@Override
			public void close() {
				// No client to release.
			}
		};
		MongoDBIMap map = new MongoDBIMap();
		map.doInit(PersistenceMongoDBConfig.create(ConstructType.IMAP, name)
				.collection(physical).exclusiveCollection(exclusive), resource);
		return map;
	}

	private static <T> T proxy(Class<T> type, InvocationHandler handler) {
		return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
	}
}
