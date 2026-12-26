/*
 * Copyright 2021-present the original author or authors.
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

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Arrays;

import org.springframework.data.couchbase.core.CouchbaseTemplate;
import org.springframework.data.couchbase.core.ReactiveCouchbaseTemplate;
import org.springframework.data.couchbase.core.support.PseudoArgs;
import org.springframework.data.couchbase.repository.CouchbaseRepository;
import org.springframework.data.couchbase.repository.ReactiveCouchbaseRepository;
import org.springframework.data.couchbase.repository.query.CouchbaseEntityInformation;

import com.couchbase.client.java.CommonOptions;

/**
 * Invocation Handler for scope/collection/options proxy for repositories
 *
 * @param <T>
 * @author Michael Reiche
 * @author 박재홍
 */
public class DynamicInvocationHandler<T> implements InvocationHandler {
	final T target;
	final Class<?> repositoryClass;
	// needed only to detect parameters of this type to look for methods with parameter of java.lang.Object
	final CouchbaseEntityInformation<?, String> entityInformation;
	final ReactiveCouchbaseTemplate reactiveTemplate;
	CommonOptions<?> options;
	String collection;
	String scope;

	public DynamicInvocationHandler(T target, CommonOptions<?> options, String collection, String scope) {
		this.target = target;
		if (target instanceof CouchbaseRepository) {
			reactiveTemplate = ((CouchbaseTemplate) ((CouchbaseRepository) target).getOperations()).reactive();
			this.entityInformation = ((CouchbaseRepository<?, String>) target).getEntityInformation();
		} else if (target instanceof ReactiveCouchbaseRepository) {
			reactiveTemplate = (ReactiveCouchbaseTemplate) ((ReactiveCouchbaseRepository) this.target).getOperations();
			this.entityInformation = ((ReactiveCouchbaseRepository<?, String>) this.target).getEntityInformation();
		} else {
			throw new RuntimeException("Unknown target type: " + target.getClass()
					+ " CouchbaseRepository.class.isAssignable:" + CouchbaseRepository.class.isAssignableFrom(target.getClass())
					+ " " + dumpInterfaces(target.getClass(), "  "));
		}
		this.options = options;
		this.collection = collection;
		this.scope = scope;
		this.repositoryClass = target.getClass();
	}

	String dumpInterfaces(Class clazz, String tab) {
		StringBuffer sb = new StringBuffer();
		sb.append(tab + "{");
		for (Class c : clazz.getInterfaces()) {
			sb.append(tab + "  " + c.getSimpleName());
			if (c.getInterfaces().length > 0)
				sb.append(dumpInterfaces(c, tab + "  "));
		}
		sb.append(tab + "}");
		return sb.toString();
	}

	@Override
	public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {

		if ("toString".equals(method.getName())) {
			return "proxy -> target:" + target;
		}
		/* Cannot fall-through to use these methods on target, as they will not retain
		 * the scope, collection and options that may already be set on the proxy
		 */

		if (method.getName().equals("withOptions")) {
			return Proxy.newProxyInstance(repositoryClass.getClassLoader(), target.getClass().getInterfaces(),
					new DynamicInvocationHandler<>(target, (CommonOptions) args[0], collection, scope));
		}

		if (method.getName().equals("withScope")) {
			return Proxy.newProxyInstance(repositoryClass.getClassLoader(), target.getClass().getInterfaces(),
					new DynamicInvocationHandler<>(target, options, collection, (String) args[0]));
		}

		if (method.getName().equals("withCollection")) {
			return Proxy.newProxyInstance(repositoryClass.getClassLoader(), target.getClass().getInterfaces(),
					new DynamicInvocationHandler<>(target, options, (String) args[0], scope));
		}

		Class<?>[] paramTypes = new Class[0];
		if (args != null) {
			// the CouchbaseRepository methods - save(entity) etc - will have a parameter type of Object instead of entityType
			// so change the paramType to match
			paramTypes = Arrays.stream(args)
					.map(o -> o == null ? null : (o.getClass() == entityInformation.getJavaType() ? Object.class : o.getClass()))
					.toArray(Class<?>[]::new);
			// Use the declared parameter to distinguish an erased ID from Iterable and Publisher overloads.
			if (method.getName().endsWith("ById") && args.length == 1) {
				paramTypes[0] = method.getParameterTypes()[0];
			}
		}

		Method theMethod = FindMethod.findMethod(repositoryClass,  method.getName(), paramTypes);
		PseudoArgs<?> arguments = setThreadLocal();

		try {
			return theMethod.invoke(target, args);
		} catch (InvocationTargetException ite) {
			throw ite.getCause();
		} finally {
			if (reactiveTemplate.getPseudoArgs() == arguments) {
				reactiveTemplate.setPseudoArgs(null);
			}
		}
	}

	private PseudoArgs<?> setThreadLocal() {
		if (reactiveTemplate.getPseudoArgs() != null) {
			throw new RuntimeException("pseudoArgs not yet consumed by previous caller");
		}
		PseudoArgs<?> arguments = new PseudoArgs<>(this.scope, this.collection, this.options);
		reactiveTemplate.setPseudoArgs(arguments);
		return arguments;
	}

}
