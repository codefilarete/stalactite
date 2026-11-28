package org.codefilarete.stalactite.engine.configurer.dslresolver;

import java.util.HashMap;
import java.util.Map;

import org.codefilarete.stalactite.engine.configurer.model.AbstractEntity;

public class MetadataSolvingCache {
	
	private final Map<AbstractEntity<?, ?, ?>, EntitySource<?, ?>> entityBuildSources = new HashMap<>();
	
	public <X, I> void put(AbstractEntity<X, I, ?> entity, EntitySource<X, I> entitySource) {
		entityBuildSources.put(entity, entitySource);
	}
	
	public boolean containsEntityType(Class<?> entityType) {
		return entityBuildSources.containsKey(entityType);
	}
	
}
