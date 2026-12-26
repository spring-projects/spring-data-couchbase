/*
 * Copyright 2026-present the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.springframework.data.couchbase.repository.support;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.data.couchbase.CouchbaseClientFactory;
import org.springframework.data.couchbase.core.CouchbaseTemplate;
import org.springframework.data.couchbase.core.ReactiveCouchbaseTemplate;
import org.springframework.data.couchbase.core.convert.MappingCouchbaseConverter;
import org.springframework.data.couchbase.core.support.PseudoArgs;
import org.springframework.data.couchbase.domain.Airport;
import org.springframework.data.couchbase.repository.CouchbaseRepository;
import org.springframework.data.couchbase.repository.DynamicProxyable;
import org.springframework.data.couchbase.repository.ReactiveCouchbaseRepository;
import org.springframework.data.couchbase.repository.config.ReactiveRepositoryOperationsMapping;
import org.springframework.data.couchbase.repository.config.RepositoryOperationsMapping;

import com.couchbase.client.java.Bucket;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.Collection;
import com.couchbase.client.java.ReactiveCluster;
import com.couchbase.client.java.ReactiveCollection;
import com.couchbase.client.java.ReactiveScope;
import com.couchbase.client.java.Scope;
import com.couchbase.client.java.kv.RemoveOptions;
import com.couchbase.client.java.query.QueryOptions;

/**
 * Unit tests for {@link DynamicInvocationHandler}.
 *
 * @author 박재홍
 */
class DynamicInvocationHandlerUnitTests {

	private final CouchbaseClientFactory clientFactory = mock();
	private final ReactiveCouchbaseTemplate template = new ReactiveCouchbaseTemplate(clientFactory,
			new MappingCouchbaseConverter());

	private ScopedRepository repository;

	@BeforeEach
	void setUp() {

		ReactiveCouchbaseRepositoryFactory factory = new ReactiveCouchbaseRepositoryFactory(
				new ReactiveRepositoryOperationsMapping(template));
		repository = factory.getRepository(ScopedRepository.class).withScope("travel").withCollection("airports");
	}

	@Test // GH-2169
	void clearsArgumentsAfterABlockingCallFails() {

		CouchbaseTemplate blocking = new CouchbaseTemplate(clientFactory, new MappingCouchbaseConverter());
		BlockingRepository scoped = new CouchbaseRepositoryFactory(new RepositoryOperationsMapping(blocking))
				.getRepository(BlockingRepository.class).withScope("travel");
		IllegalStateException failure = new IllegalStateException("Before template invocation");

		assertThatThrownBy(() -> scoped.fail(failure)).isSameAs(failure);
		assertThat(blocking.reactive().getPseudoArgs()).isNull();
		assertThat(scoped.echo("next")).isEqualTo("next");
	}

	@Test // GH-2169
	void clearsUnconsumedArgumentsWhenFragmentThrows() {

		IllegalStateException failure = new IllegalStateException("Before template invocation");

		assertThatThrownBy(() -> repository.fail(failure)).isSameAs(failure);
		assertThat(template.getPseudoArgs()).isNull();
		assertThat(repository.echo("next")).isEqualTo("next");
	}

	@Test // GH-2169
	void clearsUnconsumedArgumentsWhenMethodReturns() {

		assertThat(repository.echo("value")).isEqualTo("value");
		assertThat(template.getPseudoArgs()).isNull();
	}

	@Test // GH-2169
	void clearsArgumentsBeforeSubscription() {

		Mono<Void> delete = repository.deleteAll(Flux.empty());

		assertThat(template.getPseudoArgs()).isNull();
		StepVerifier.create(delete).verifyComplete();
	}

	@Test // GH-2169
	void retainsArgumentsFromAnOuterInvocation() {

		PseudoArgs<?> outer = new PseudoArgs<>("outer", "airports", null);
		template.setPseudoArgs(outer);

		assertThatThrownBy(() -> repository.echo("nested")).hasMessageContaining("pseudoArgs not yet consumed");
		assertThat(template.getPseudoArgs()).isSameAs(outer);
	}

	@Test // GH-2169
	void retainsArgumentsInstalledByTheTarget() {

		PseudoArgs<?> other = new PseudoArgs<>("other", "cities", null);

		repository.replaceArguments(other);

		assertThat(template.getPseudoArgs()).isSameAs(other);
	}

	@Test // GH-2169
	void appliesOptionsToDeferredDeletesOnAnotherThread() {

		ReactiveCollection reactive = stubRemovals();
		RemoveOptions options = RemoveOptions.removeOptions();

		List<String> ids = new ArrayList<>(List.of("key"));
		Mono<Void> delete = repository.withOptions(options).deleteAllById(ids);
		ids.set(0, "other");

		assertThat(template.getPseudoArgs()).isNull();
		StepVerifier.create(delete.subscribeOn(Schedulers.boundedElastic())).verifyComplete();
		verify(reactive).remove(eq("key"), same(options));
	}

	@Test // GH-2169
	void restoresSubscriberArgumentsWhenCreatingADeleteFails() {

		IllegalArgumentException failure = new IllegalArgumentException("Unknown scope");
		when(clientFactory.withScope("travel")).thenThrow(failure);
		Mono<Void> delete = repository.deleteAllById(List.of("key"));
		PseudoArgs<?> outer = new PseudoArgs<>("other", "cities", null);
		template.setPseudoArgs(outer);

		StepVerifier.create(delete).expectErrorMatches(error -> error == failure).verify();

		assertThat(template.getPseudoArgs()).isSameAs(outer);
	}

	@Test // GH-2169
	void resolvesPublisherIdsBeforeApplyingTheOptions() {

		ReactiveCollection reactive = stubRemovals();
		RemoveOptions options = RemoveOptions.removeOptions();

		Mono<Void> delete = repository.withOptions(options).deleteById(Mono.just("key"));

		assertThat(template.getPseudoArgs()).isNull();
		StepVerifier.create(delete.subscribeOn(Schedulers.boundedElastic())).verifyComplete();
		verify(reactive).remove(eq("key"), same(options));
	}

	@Test // GH-2169
	void capturesArgumentsBeforeResolvingReactiveQueryParameters() {

		Bucket bucket = mock();
		Scope scope = mock();
		ReactiveScope reactive = mock();
		Cluster cluster = mock();
		ReactiveCluster fallback = mock();
		when(clientFactory.getCluster()).thenReturn(cluster);
		when(cluster.reactive()).thenReturn(fallback);
		when(fallback.query(anyString(), any(QueryOptions.class))).thenReturn(Mono.empty());
		when(clientFactory.getBucket()).thenReturn(bucket);
		when(bucket.name()).thenReturn("travel-sample");
		when(clientFactory.withScope(any())).thenReturn(clientFactory);
		when(clientFactory.getScope()).thenReturn(scope);
		when(scope.reactive()).thenReturn(reactive);
		when(reactive.query(anyString(), any(QueryOptions.class))).thenReturn(Mono.empty());
		QueryOptions options = QueryOptions.queryOptions();

		Flux<Airport> result = repository.withOptions(options).findAllByIata(Mono.just("ICN"));

		assertThat(template.getPseudoArgs()).isNull();
		StepVerifier.create(result.subscribeOn(Schedulers.boundedElastic())).verifyComplete();
		PseudoArgs<?> outer = new PseudoArgs<>("other", "cities", null);
		template.setPseudoArgs(outer);
		StepVerifier.create(result).verifyComplete();

		assertThat(template.getPseudoArgs()).isSameAs(outer);
		verify(clientFactory, times(2)).withScope("travel");
		verify(reactive, times(2)).query(contains("airports"), same(options));
	}

	private ReactiveCollection stubRemovals() {

		Collection collection = mock();
		ReactiveCollection reactive = mock();
		when(clientFactory.withScope("travel")).thenReturn(clientFactory);
		when(clientFactory.getCollection("airports")).thenReturn(collection);
		when(collection.reactive()).thenReturn(reactive);
		when(reactive.remove(anyString(), any())).thenReturn(Mono.empty());
		return reactive;
	}

	interface Fragment {

		default void fail(RuntimeException failure) {
			throw failure;
		}

		default String echo(String value) {
			return value;
		}
	}

	interface ScopedRepository
			extends ReactiveCouchbaseRepository<Airport, String>, DynamicProxyable<ScopedRepository>, Fragment {

		default void replaceArguments(PseudoArgs<?> replacement) {
			((ReactiveCouchbaseTemplate) getOperations()).setPseudoArgs(replacement);
		}

		Flux<Airport> findAllByIata(Mono<String> iata);
	}

	interface BlockingRepository
			extends CouchbaseRepository<Airport, String>, DynamicProxyable<BlockingRepository>, Fragment {}
}
