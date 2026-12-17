/*
 * Copyright 2021-present the original author or authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *        https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.springframework.data.couchbase.core;

import reactor.core.publisher.Mono;

import org.springframework.data.couchbase.core.util.ByteUtils;
import java.time.Instant;

import org.springframework.data.couchbase.core.convert.translation.TranslationService;
import org.springframework.data.couchbase.core.mapping.CouchbaseDocument;
import org.springframework.data.couchbase.transaction.CouchbaseResourceHolder;

/**
 * ReactiveTemplateSupport
 *
 * @author Michael Reiche
 * @author Emilien Bevierre
 * @author Artur Kalimullin
 */
public interface ReactiveTemplateSupport {

	Mono<CouchbaseDocument> encodeEntity(Object entityToEncode);

	default <T> Mono<SourceAwareDocument<T>> encodeEntityWithSource(T entityToEncode) {
		return encodeEntity(entityToEncode).map(converted -> new SourceAwareDocument<>(entityToEncode, converted));
	}

	<T> Mono<T> decodeEntity(Object id, String source, Long cas, Instant expiryTime, Class<T> entityClass, String scope,
			String collection, Object txResultHolder, CouchbaseResourceHolder holder);

	default <T> Mono<T> decodeEntity(Object id, byte[] source, Long cas, Instant expiryTime, Class<T> entityClass,
			String scope, String collection, Object txResultHolder, CouchbaseResourceHolder holder) {
		return decodeEntity(id, ByteUtils.getString(source), cas, expiryTime, entityClass, scope,
				collection, txResultHolder, holder);
	}

	<T> Mono<T> applyResult(T entity, CouchbaseDocument converted, Object id, Long cas,
			Object txResultHolder, CouchbaseResourceHolder holder);

	Long getCas(Object entity);

	Object getId(Object entity);

	String getJavaNameForEntity(Class<?> clazz);

	TranslationService getTranslationService();
}
