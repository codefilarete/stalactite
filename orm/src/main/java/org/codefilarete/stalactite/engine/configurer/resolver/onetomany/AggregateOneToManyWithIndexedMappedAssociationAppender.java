package org.codefilarete.stalactite.engine.configurer.resolver.onetomany;

import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Function;

import org.codefilarete.stalactite.engine.configurer.model.DirectRelationJoin;
import org.codefilarete.stalactite.engine.configurer.model.EntityPolymorphism;
import org.codefilarete.stalactite.engine.configurer.model.PolymorphicEntity;
import org.codefilarete.stalactite.engine.configurer.model.ResolvedOneToManyRelation;
import org.codefilarete.stalactite.engine.configurer.resolver.AggregateResolver.GraftPoint;
import org.codefilarete.stalactite.engine.configurer.resolver.polymorphism.GraftableRelation;
import org.codefilarete.stalactite.engine.configurer.resolver.polymorphism.PolymorphicSkeletonAppender;
import org.codefilarete.stalactite.engine.configurer.resolver.separatefetch.FirstPhaseIndexedManyRelationLoader;
import org.codefilarete.stalactite.engine.configurer.resolver.separatefetch.SecondPhaseIndexedManyRelationSelectListener;
import org.codefilarete.stalactite.engine.configurer.resolver.separatefetch.ThreadLocalIndexedRelationStorage;
import org.codefilarete.stalactite.engine.listener.SelectListener;
import org.codefilarete.stalactite.engine.runtime.ConfiguredEntityReader;
import org.codefilarete.stalactite.engine.runtime.load.EntityInflater.EntityMappingAdapter;
import org.codefilarete.stalactite.engine.runtime.load.EntityJoinTree;
import org.codefilarete.stalactite.engine.runtime.load.EntityTreeInflater;
import org.codefilarete.stalactite.engine.runtime.load.JoinNode;
import org.codefilarete.stalactite.engine.runtime.onetomany.IndexedAssociationTableManyRelationDescriptor.InMemoryRelationHolder;
import org.codefilarete.stalactite.mapping.EntityMapping;
import org.codefilarete.stalactite.mapping.id.assembly.IdentifierAssembler;
import org.codefilarete.stalactite.query.api.Fromable;
import org.codefilarete.stalactite.query.api.Selectable;
import org.codefilarete.stalactite.sql.ddl.structure.Column;
import org.codefilarete.stalactite.sql.ddl.structure.KeyMapping;
import org.codefilarete.stalactite.sql.ddl.structure.Table;
import org.codefilarete.stalactite.sql.result.ColumnedRow;
import org.codefilarete.tool.collection.Collections;
import org.codefilarete.tool.collection.KeepOrderSet;

import static org.codefilarete.stalactite.engine.runtime.load.EntityJoinTree.JoinType.OUTER;
import static org.codefilarete.stalactite.engine.runtime.load.EntityJoinTree.ROOT_JOIN_NAME;
import static org.codefilarete.stalactite.sql.result.BeanRelationFixer.ofReverseSetter;

public class AggregateOneToManyWithIndexedMappedAssociationAppender {
	
	private final PolymorphicSkeletonAppender polymorphicSkeletonAppender = new PolymorphicSkeletonAppender();
	
	public <SRC, SRCID, TRGT, TRGTID, S extends Collection<TRGT>, LEFTTABLE extends Table<LEFTTABLE>, RIGHTTABLE extends Table<RIGHTTABLE>>
	GraftPoint append(ResolvedOneToManyRelation<SRC, TRGT, S, SRCID, TRGTID, LEFTTABLE, RIGHTTABLE> relation,
	                  ConfiguredEntityReader<SRC, SRCID, LEFTTABLE> sourceReader,
	                  ConfiguredEntityReader<TRGT, TRGTID, RIGHTTABLE> targetReader,
	                  String mountPoint,
	                  EntityJoinTree<SRC, SRCID> aggregateTree) {
		
		// Preparing for next iteration
		// Note that we can't set the correct generics types to the GraftPoint instance
		// because we go a step further in the relation by shifting the types from SRC to TRGT
		GraftPoint result;
		
		DirectRelationJoin<LEFTTABLE, RIGHTTABLE, SRCID> join = (DirectRelationJoin<LEFTTABLE, RIGHTTABLE, SRCID>) relation.getJoin();
		Column<RIGHTTABLE, Integer> indexingColumn = relation.getIndexingMappedColumn();
		
		EntityMapping<TRGT, TRGTID, RIGHTTABLE> targetPersisterMapping = targetReader.getMapping();
		IdentifierAssembler<TRGTID, ?> targetIdentifierAssembler = targetPersisterMapping.getIdMapping().getIdentifierAssembler();
		if (relation.isFetchedSeparately()) {
			result = appendWithSeparateFetch(relation, sourceReader, targetReader, mountPoint, aggregateTree, targetIdentifierAssembler, indexingColumn, join);
		} else {
			Function<ColumnedRow, Object> duplicateIdentifierProvider;
			Set<Column<RIGHTTABLE, ?>> columnsToSelect = new HashSet<>(targetPersisterMapping.getTargetTable().getPrimaryKey().getColumns());
			columnsToSelect.add(indexingColumn);
			duplicateIdentifierProvider = (columnedRow) -> {
				TRGTID identifier = targetIdentifierAssembler.assemble(columnedRow);
				Integer targetEntityIndex = columnedRow.get(indexingColumn);
				return identifier + "-" + targetEntityIndex;
			};
			
			// Implementation note: we keep the object indexes and put the sorted entities in a temporary Collection, then add them all to the target List
			InMemoryRelationHolder<SRC, SRCID, TRGT, S> inMemoryRelationFixer = new InMemoryRelationHolder<>(
					sourceReader.getMapping()::getId,
					relation.getAccessor(),
					relation.getComponentFactory(),
					relation.getMappedByAccessor()
			);
			sourceReader.addSelectListener(new SelectListener<SRC, SRCID>() {
				@Override
				public void beforeSelect(Iterable<SRCID> ids) {
					inMemoryRelationFixer.init();
				}
				
				@Override
				public void afterSelect(Set<? extends SRC> result) {
					inMemoryRelationFixer.applySort(result);
					cleanContext();
				}
				
				@Override
				public void onSelectError(Iterable<SRCID> ids, RuntimeException exception) {
					cleanContext();
				}
				
				private void cleanContext() {
					inMemoryRelationFixer.clear();
				}
			});
			
			if (relation.getTargetEntity() instanceof PolymorphicEntity) {
				EntityPolymorphism<TRGT, TRGTID> polymorphism = ((PolymorphicEntity<TRGT, TRGTID, RIGHTTABLE>) relation.getTargetEntity()).getPolymorphism();
				
				GraftableRelation<SRC, TRGT, TRGTID, LEFTTABLE, RIGHTTABLE, SRCID> graftableRelation = new GraftableRelation<>(
						join.getLeftKey(),
						join.getRightKey(),
						relation.getAccessor(),
						ofReverseSetter(relation.getMappedByAccessor()),	// we only manage the reverse setter because the indexation is handled by the InMemoryRelationHolder
						relation.getTargetEntity());
				result = polymorphicSkeletonAppender.append(
						aggregateTree,
						polymorphism,
						targetReader,
						graftableRelation,
						mountPoint);
			} else {
				String manyJoinName = aggregateTree.addRelationJoin(
						mountPoint,
						new EntityMappingAdapter<>(targetPersisterMapping),
						relation.getAccessor(),
						join.getLeftKey(),
						join.getRightKey(),
						null,
						OUTER,
						ofReverseSetter(relation.getMappedByAccessor()),	// we only manage the reverse setter because the indexation is handled by the InMemoryRelationHolder
						columnsToSelect,
						duplicateIdentifierProvider);
				result = new GraftPoint(relation.getTargetEntity(), targetReader, manyJoinName, aggregateTree);
			}
			JoinNode<TRGT, Fromable> manyJoinNode = (JoinNode<TRGT, Fromable>) aggregateTree.getJoin(result.getParentJoinPoint());
			JoinNode<SRC, Fromable> sourceJoinNode = (JoinNode<SRC, Fromable>) aggregateTree.getJoin(mountPoint);
			manyJoinNode.setConsumptionListener((trgt, columnValueProvider) -> {
				ColumnedRow sourceRowDecoder = EntityTreeInflater.currentContext().getDecoder(sourceJoinNode);
				SRCID sourceId = sourceReader.getMapping().getIdMapping().getIdentifierAssembler().assemble(sourceRowDecoder);
				Integer index = columnValueProvider.get(indexingColumn);
				inMemoryRelationFixer.addIndex(sourceId, trgt, index);
			});
		}
		return result;
	}
	
	private <SRC, SRCID, TRGT, TRGTID, S extends Collection<TRGT>, LEFTTABLE extends Table<LEFTTABLE>, RIGHTTABLE extends Table<RIGHTTABLE>>
	GraftPoint<TRGT, TRGTID, RIGHTTABLE, SRC, SRCID>
	appendWithSeparateFetch(ResolvedOneToManyRelation<SRC, TRGT, S, SRCID, TRGTID, LEFTTABLE, RIGHTTABLE> relation,
							ConfiguredEntityReader<SRC, SRCID, LEFTTABLE> sourceReader,
							ConfiguredEntityReader<TRGT, TRGTID, RIGHTTABLE> targetReader,
							String mountPoint,
							EntityJoinTree<SRC, SRCID> aggregateTree,
							IdentifierAssembler<TRGTID, ?> targetIdentifierAssembler,
							Column<RIGHTTABLE, Integer> indexingColumn,
							DirectRelationJoin<LEFTTABLE, RIGHTTABLE, SRCID> join) {
		// the target entity is joined onto the loader's tree so that association records and target entities are
		// loaded by one and only one query. Entities are gathered in memory to be sewn onto their owner afterward,
		// since the owner is not part of that query.
		ThreadLocalIndexedRelationStorage<SRC, TRGTID> current2PhasesLoadContext = new ThreadLocalIndexedRelationStorage<>();
		if (relation.getTargetEntity() instanceof PolymorphicEntity) {
			
			EntityPolymorphism<TRGT, Object> polymorphism = ((PolymorphicEntity<TRGT, Object, RIGHTTABLE>) relation.getTargetEntity()).getPolymorphism();
			
			Set<Column<RIGHTTABLE, ?>> columnsToSelect = Collections.cat(HashSet::new,
					targetReader.<RIGHTTABLE>getMainTable().getPrimaryKey().getColumns(),
					join.getRightKey().getColumns(),
					java.util.Collections.singleton(indexingColumn));
			polymorphicSkeletonAppender.appendForSeparateLoad(
					aggregateTree,
					polymorphism,
					targetReader,
					mountPoint,
					(trgtIdRowReader, selectables) -> new FirstPhaseIndexedManyRelationLoader<>(trgtIdRowReader,
							selectables,
							current2PhasesLoadContext,
							row -> row.get(indexingColumn)),
					new KeyMapping<>(join.getLeftKey(), join.getRightKey()),
					columnsToSelect);
			
			sourceReader.addSelectListener(new SecondPhaseIndexedManyRelationSelectListener<>(
					current2PhasesLoadContext,
					targetReader.getMapping()::getId,
					targetReader,
					relation.getRelationFixer()::apply
			));
		} else {
			// here is the logic below :
			// - we collect the SRC-Index-TRGTID on the join: see FirstPhaseIndexedManyRelationLoader usage hereafter
			// - then we trigger the target entities collect on the afterSelect of the source, which can apply the relation
			FirstPhaseIndexedManyRelationLoader<SRC, TRGTID> firstPhaseCollector = new FirstPhaseIndexedManyRelationLoader<>(
					targetIdentifierAssembler::assemble,
					targetIdentifierAssembler.getColumns(),
					current2PhasesLoadContext,
					indexingColumn);
			Set<Selectable<?>> selectableColumns = new KeepOrderSet<>(firstPhaseCollector.getSelectableColumns());
			// we add the index column to make it available to the first-phase loader
			selectableColumns.add(indexingColumn);
			aggregateTree.addMergeJoin(mountPoint,
					// we give the targetIdentifierAssembler column to ensure it can assemble the id from the ColumnedRow
					firstPhaseCollector,
					join.getLeftKey(),
					join.getRightKey(),
					OUTER,
					selectableColumns);
			
			// adding second phase loader
			sourceReader.addSelectListener(new SecondPhaseIndexedManyRelationSelectListener<>(
					firstPhaseCollector,
					targetReader.getMapping()::getId,
					targetReader,
					relation.getRelationFixer()::apply
			));
		}
		return new GraftPoint(relation.getTargetEntity(), targetReader, ROOT_JOIN_NAME, targetReader.getEntityJoinTree());
	}
}
