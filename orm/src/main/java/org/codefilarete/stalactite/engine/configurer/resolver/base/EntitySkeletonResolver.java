package org.codefilarete.stalactite.engine.configurer.resolver.base;

import org.codefilarete.stalactite.engine.PersistenceContext;
import org.codefilarete.stalactite.engine.configurer.model.AbstractEntity;
import org.codefilarete.stalactite.engine.configurer.model.Entity;
import org.codefilarete.stalactite.engine.configurer.model.PolymorphicEntity;
import org.codefilarete.stalactite.engine.configurer.resolver.CreatedPersisterCollector;
import org.codefilarete.stalactite.engine.configurer.resolver.DelegatingReadWriteEntityExecutor;
import org.codefilarete.stalactite.engine.configurer.resolver.polymorphism.PolymorphicSkeletonResolver;
import org.codefilarete.stalactite.sql.ddl.structure.Table;

/**
 * Creates a {@link org.codefilarete.stalactite.engine.EntityPersister} for either a non-polymorphic entity or a
 * polymorphic one.
 * This class acts as a delegator to either {@link SkeletonAggregateResolver} or {@link PolymorphicSkeletonResolver}
 * depending on the entity type.
 * 
 * @author Guillaume Mary
 */
public class EntitySkeletonResolver implements EntityResolver {
	
	private final SkeletonAggregateResolver skeletonAggregateResolver;
	private final PolymorphicSkeletonResolver polymorphicSkeletonResolver;
	
	public EntitySkeletonResolver(PersistenceContext persistenceContext) {
		this.skeletonAggregateResolver = new SkeletonAggregateResolver(persistenceContext);
		this.polymorphicSkeletonResolver = new PolymorphicSkeletonResolver(persistenceContext);
	}
	
	@Override
	public <TRGT, TRGTID, TRGTTABLE extends Table<TRGTTABLE>>
	DelegatingReadWriteEntityExecutor<TRGT, TRGTID> resolve(AbstractEntity<TRGT, TRGTID, TRGTTABLE> targetEntity,
															CreatedPersisterCollector<TRGT, TRGTID> persisterCollector) {
		
		DelegatingReadWriteEntityExecutor<TRGT, TRGTID> targetPersister;
		if (targetEntity instanceof PolymorphicEntity) {
			PolymorphicEntity<TRGT, TRGTID, TRGTTABLE> polymorphicEntity = (PolymorphicEntity<TRGT, TRGTID, TRGTTABLE>) targetEntity;
			targetPersister = polymorphicSkeletonResolver.resolve((PolymorphicEntity<TRGT, TRGTID, ?>) polymorphicEntity, persisterCollector);
		} else {
			targetPersister = skeletonAggregateResolver.resolve((Entity<TRGT, TRGTID, ?>) targetEntity, persisterCollector);
		}
		return targetPersister;
	}
}
