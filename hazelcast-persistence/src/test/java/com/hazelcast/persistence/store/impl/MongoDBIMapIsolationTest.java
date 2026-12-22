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
	@DisplayName("销毁共享缓存只删除本缓存的记录")
	void scenario2() {
		MongoDBIMap a = open("A", false);
		MongoDBIMap b = open("B", false);
		a.store("k", new Document());
		Document rowA = replacement;
		b.store("k", new Document());
		Document rowB = replacement;
		b.destroy();
		assertFalse(dropped);
		assertTrue(rowB.entrySet().containsAll(filter.entrySet()));
		assertFalse(rowA.entrySet().containsAll(filter.entrySet()));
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
	@DisplayName("缓存名与集合名相同也不能误匹配历史共享记录")
	void scenario5() {
		MongoDBIMap map = open(COLLECTION, false);
		map.doClear();
		assertFalse(new Document("imap", COLLECTION).entrySet().containsAll(filter.entrySet()));
	}

	// Record driver calls without running a MongoDB server in the unit suite.
	private MongoDBIMap open(String name, boolean exclusive) {
		MongoDBResource resource = new MongoDBResource() {
			@Override
			public MongoDatabase getMongoDatabase() {
				return proxy(MongoDatabase.class, (p, m, args) -> new Document("version", "7.0.11"));
			}

			@Override
			@SuppressWarnings("unchecked")
			public MongoCollection<Document> getMongoCollection() {
				return proxy(MongoCollection.class, (p, m, args) -> switch (m.getName()) {
					case "getNamespace" -> new MongoNamespace("test", COLLECTION);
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
				.collection(COLLECTION).exclusiveCollection(exclusive), resource);
		return map;
	}

	private static <T> T proxy(Class<T> type, InvocationHandler handler) {
		return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
	}
}
