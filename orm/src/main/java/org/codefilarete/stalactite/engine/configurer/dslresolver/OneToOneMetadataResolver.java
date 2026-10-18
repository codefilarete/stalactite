package org.codefilarete.stalactite.engine.configurer.dslresolver;

import java.util.Set;

import org.codefilarete.reflection.AccessorByMethodReference;
import org.codefilarete.reflection.AccessorDefinition;
import org.codefilarete.reflection.Accessors;
import org.codefilarete.reflection.Mutator;
import org.codefilarete.reflection.ReadWritePropertyAccessPoint;
import org.codefilarete.stalactite.dsl.entity.EntityMappingConfiguration;
import org.codefilarete.stalactite.dsl.naming.ForeignKeyNamingStrategy;
import org.codefilarete.stalactite.dsl.naming.JoinColumnNamingStrategy;
import org.codefilarete.stalactite.dsl.naming.UniqueConstraintNamingStrategy;
import org.codefilarete.stalactite.engine.configurer.NamingConfiguration;
import org.codefilarete.stalactite.engine.configurer.dslresolver.InheritanceConfigurationResolver.ResolvedConfiguration;
import org.codefilarete.stalactite.engine.configurer.dslresolver.MetadataSolvingCache.EntitySource;
import org.codefilarete.stalactite.engine.configurer.model.AbstractEntity;
import org.codefilarete.stalactite.engine.configurer.model.DirectRelationJoin;
import org.codefilarete.stalactite.engine.configurer.model.PolymorphicEntity;
import org.codefilarete.stalactite.engine.configurer.model.ResolvedOneToOneRelation;
import org.codefilarete.stalactite.engine.configurer.onetoone.OneToOneRelation;
import org.codefilarete.stalactite.sql.ConnectionConfiguration;
import org.codefilarete.stalactite.sql.Dialect;
import org.codefilarete.stalactite.sql.ddl.structure.Column;
import org.codefilarete.stalactite.sql.ddl.structure.ForeignKey;
import org.codefilarete.stalactite.sql.ddl.structure.Key;
import org.codefilarete.stalactite.sql.ddl.structure.Key.KeyBuilder;
import org.codefilarete.stalactite.sql.ddl.structure.KeyMapping;
import org.codefilarete.stalactite.sql.ddl.structure.PrimaryKey;
import org.codefilarete.stalactite.sql.ddl.structure.Table;
import org.codefilarete.stalactite.sql.result.BeanRelationFixer;
import org.codefilarete.tool.collection.KeepOrderSet;

import static org.codefilarete.tool.Nullable.nullable;
import static org.codefilarete.tool.collection.Iterables.first;

public class OneToOneMetadataResolver {
	
	private final Dialect dialect;
	private final ConnectionConfiguration connectionConfiguration;
	
	public OneToOneMetadataResolver(Dialect dialect, ConnectionConfiguration connectionConfiguration) {
		this.dialect = dialect;
		this.connectionConfiguration = connectionConfiguration;
	}
	
	<C, I> Set<EntitySource<?, ?>> resolve(EntitySource<C, I> source) {
		KeepOrderSet<EntitySource<?, ?>> targetEntities = new KeepOrderSet<>();
		// configuring one-to-ones owned by this entity
		source.getResolvedConfigurations().forEach(resolvedConfiguration -> {
			targetEntities.addAll(resolve(source.getEntity(), resolvedConfiguration.getMappingConfiguration()));
		});
		return targetEntities;
	}
	
	private <C, I> Set<EntitySource<?, ?>> resolve(AbstractEntity<C, I, ?> entity, EntityMappingConfiguration<C, I> mappingConfiguration) {
		KeepOrderSet<EntitySource<?, ?>> targetEntities = new KeepOrderSet<>();
		mappingConfiguration.getOneToOnes().forEach(oneToOne -> {
			EntitySource<Object, Object> resolve = this.resolve(entity, oneToOne);
			targetEntities.add(resolve);
		});
		// treating relations embedded in insets
		mappingConfiguration.getPropertiesMapping().getInsets().forEach(inset -> {
			inset.getConfigurationProvider().getConfiguration().getOneToOnes().forEach(oneToOne -> {
				EntitySource<Object, Object> resolve = this.resolve(entity, oneToOne.embedInto(inset.getAccessor()));
				targetEntities.add(resolve);
			});
		});
		return targetEntities;
	}
	
	<SRC, TRGT, SRCID, TRGTID, SRCTABLE extends Table<SRCTABLE>, TRGTTABLE extends Table<TRGTTABLE>>
	EntitySource<TRGT, TRGTID> resolve(AbstractEntity<SRC, SRCID, SRCTABLE> source, OneToOneRelation<SRC, TRGT, TRGTID> oneToOne) {
		
		EntitySource<TRGT, TRGTID> targetEntitySource = buildTargetEntity(oneToOne);
		NamingConfiguration namingConfiguration = first(targetEntitySource.getResolvedConfigurations()).getNamingConfiguration();
		
		DirectRelationJoin<SRCTABLE, TRGTTABLE, ?> tablesJoin = null;
		BeanRelationFixer<SRC, TRGT> relationFixer;
		AbstractEntity<TRGT, TRGTID, TRGTTABLE> targetEntity = targetEntitySource.getEntity();
		if (oneToOne.isRelationOwnedByTarget()) {
			// target owns the relation
			OneToOneOwnedByTargetHelper<SRC, TRGT, SRCID, TRGTID, SRCTABLE, TRGTTABLE> helper = new OneToOneOwnedByTargetHelper<>();
			KeyMapping<TRGTTABLE, SRCTABLE, SRCID> foreignKey;
			if (source.isTablePerClass()) {
				// we don't create the foreign key targeting a table-per-class because target columns should reference different tables (one per sub-entity) which databases do not allow
				foreignKey = helper.createKeyMappingColumns(oneToOne, source.getTable().getPrimaryKey(), targetEntity.getTable(), namingConfiguration.getJoinColumnNamingStrategy());
			} else {
				if (targetEntity.isTablePerClass()) {
					// the foreign key is created from the source table, but, actually, it's not a real foreign key.
					// Indeed, the source table is a table-per-class template one and doesn't exist in the database schema.
					// However, we must add the foreign key columns on each sub-entity table because they are independent tables.
					foreignKey = helper.createKeyMappingColumns(oneToOne, source.getTable().getPrimaryKey(), targetEntity.getTable(), namingConfiguration.getJoinColumnNamingStrategy());
					((PolymorphicEntity<TRGT, TRGTID, TRGTTABLE>) targetEntity).getPolymorphism().getSubEntities().forEach(subEntity -> {
						// Adding the foreign key of the sub-entity to the target entity because we're in table-per-class polymorphism
						// Note that we don't reuse the foreign key created from the source table because it will share
						// the constraint name which is not supported by all database vendors
						ForeignKey<TRGTTABLE, SRCTABLE, SRCID> subEntityForeignKey = helper.createForeignKeyColumns(oneToOne, source.getTable().getPrimaryKey(), (TRGTTABLE) subEntity.getTable(), namingConfiguration.getJoinColumnNamingStrategy(), namingConfiguration.getForeignKeyNamingStrategy());
						// eventually adding unique constraint
						if (oneToOne.isUnique() && !foreignKey.isComposed()) {
							helper.addUniqueConstraint(subEntityForeignKey, namingConfiguration.getUniqueConstraintNamingStrategy(), oneToOne.getReverseAccessor().getAccessor());
						}
					});
				} else {
					foreignKey = helper.createForeignKeyColumns(oneToOne, source.getTable().getPrimaryKey(), targetEntity.getTable(), namingConfiguration.getJoinColumnNamingStrategy(), namingConfiguration.getForeignKeyNamingStrategy());
					
					// eventually adding unique constraint
					if (oneToOne.isUnique() && !foreignKey.isComposed()) {
						helper.addUniqueConstraint(foreignKey, namingConfiguration.getUniqueConstraintNamingStrategy(), oneToOne.getReverseAccessor().getAccessor());
					}
				}
			}
			tablesJoin = new DirectRelationJoin<>(foreignKey.getReferencedKey(), foreignKey);
			
			relationFixer = determineRelationFixer(oneToOne);
		} else {
			// source owns the relation
			OneToOneOwnedBySourceHelper<SRC, TRGT, SRCID, TRGTID, SRCTABLE, TRGTTABLE> helper = new OneToOneOwnedBySourceHelper<>();
			KeyMapping<SRCTABLE, TRGTTABLE, TRGTID> foreignKey;
			if (targetEntity.isTablePerClass()) {
				// we don't create the foreign key targeting a table-per-class because source columns should reference different tables (one per sub-entity) which databases do not allow
				foreignKey = helper.createKeyMappingColumns(oneToOne, source.getTable(), targetEntity.getTable().getPrimaryKey(), namingConfiguration.getJoinColumnNamingStrategy());
			} else {
				if (source.isTablePerClass()) {
					// the foreign key is created from the source table, but, actually, it's not a real foreign key.
					// Indeed, the source table is a table-per-class template one and doesn't exist in the database schema.
					// However, we must add the foreign key columns on each sub-entity table because they are independent tables.
					foreignKey = helper.createKeyMappingColumns(oneToOne, source.getTable(), targetEntity.getTable().getPrimaryKey(), namingConfiguration.getJoinColumnNamingStrategy());
					((PolymorphicEntity<SRC, SRCID, SRCTABLE>) source).getPolymorphism().getSubEntities().forEach(subEntity -> {
						// Adding the foreign key of the sub-entity to the target entity because we're in table-per-class polymorphism
						// Note that we don't reuse the foreign key created from the source table because it will share
						// the constraint name which is not supported by all database vendors
						ForeignKey<SRCTABLE, TRGTTABLE, TRGTID> subEntityForeignKey = helper.createForeignKeyColumns(oneToOne, (SRCTABLE) subEntity.getTable(), targetEntity.getTable().getPrimaryKey(), namingConfiguration.getJoinColumnNamingStrategy(), namingConfiguration.getForeignKeyNamingStrategy());
						// eventually adding unique constraint
						if (oneToOne.isUnique() && !foreignKey.isComposed()) {
							helper.addUniqueConstraint(subEntityForeignKey, namingConfiguration.getUniqueConstraintNamingStrategy(), oneToOne.getTargetProvider());
						}
					});
				} else {
					foreignKey = helper.createForeignKeyColumns(oneToOne, source.getTable(), targetEntity.getTable().getPrimaryKey(), namingConfiguration.getJoinColumnNamingStrategy(), namingConfiguration.getForeignKeyNamingStrategy());
					
					// eventually adding unique constraint
					if (oneToOne.isUnique() && !foreignKey.isComposed()) {
						helper.addUniqueConstraint((ForeignKey<SRCTABLE, TRGTTABLE, TRGTID>) foreignKey, namingConfiguration.getUniqueConstraintNamingStrategy(), oneToOne.getTargetProvider());
					}
				}
			}
			tablesJoin = new DirectRelationJoin<>(foreignKey);
			
			relationFixer = BeanRelationFixer.of(oneToOne.getTargetProvider());
		}
		
		ResolvedOneToOneRelation<SRC, TRGT, SRCTABLE, TRGTTABLE, ?> entitiesLink = new ResolvedOneToOneRelation<>(
				targetEntity,
				oneToOne.getTargetProvider(),
				oneToOne.getRelationMode(),
				oneToOne.isFetchedSeparately(),
				tablesJoin,
				relationFixer,
				oneToOne.isRelationOwnedByTarget(),
				!oneToOne.isNullable()
		);
		source.addRelation(entitiesLink);
		
		return targetEntitySource;
	}
	
	private <SRC, TRGT, TRGTID> EntitySource<TRGT, TRGTID> buildTargetEntity(OneToOneRelation<SRC, TRGT, TRGTID> oneToOne) {
		InheritanceConfigurationResolver<TRGT, TRGTID> inheritanceConfigurationResolver = new InheritanceConfigurationResolver<>();
		KeepOrderSet<ResolvedConfiguration<?, TRGTID>> ancestorsConfigurations = inheritanceConfigurationResolver.resolveConfigurations(oneToOne.getTargetMappingConfiguration());
		
		InheritanceMetadataResolver<TRGT, TRGTID, ?> keyMappingApplier = new InheritanceMetadataResolver<>(dialect, connectionConfiguration);
		return keyMappingApplier.resolve(ancestorsConfigurations);
	}
	
	<SRC, TRGT> BeanRelationFixer<SRC, TRGT> determineRelationFixer(OneToOneRelation<SRC, TRGT, ?> oneToOneRelation) {
		Mutator<SRC, TRGT> sourceIntoTargetFixer = oneToOneRelation.getTargetProvider();
		BeanRelationFixer<SRC, TRGT> result;
		
		if (oneToOneRelation.getReverseGetter() != null) {
			AccessorByMethodReference<TRGT, SRC> localReverseGetter = Accessors.accessorByMethodReference(oneToOneRelation.getReverseGetter());
			AccessorDefinition accessorDefinition = AccessorDefinition.giveDefinition(localReverseGetter);
			
			// we take advantage of foreign key computing and presence of AccessorDefinition to build relation fixer which is needed lately in determineRelationFixer(..) 
			Mutator<TRGT, SRC> targetIntoSourceFixer = Accessors.mutatorByMethod(accessorDefinition.getDeclaringClass(), accessorDefinition.getName());
			result = (src, target) -> {
				// fixing source on target
				if (target != null) {    // prevent NullPointerException, actually means no linked entity (null relation), so nothing to do
					targetIntoSourceFixer.set(target, src);
				}
				// fixing target on source
				sourceIntoTargetFixer.set(src, target);
			};
		} else if (oneToOneRelation.getReverseSetter() != null) {
			// we take advantage of foreign key computing and presence of AccessorDefinition to build relation fixer which is needed lately in determineRelationFixer(..) 
			result = (target, input) -> {
				// fixing target on source side
				oneToOneRelation.getReverseSetter().set(input, target);
				// fixing source on target side
				sourceIntoTargetFixer.set(target, input);
			};
		} else {
			// non bidirectional relation : relation is owned by target without defining any way to fix it in memory
			// we can only fix target on source side
			result = sourceIntoTargetFixer::set;
		}
		
		return result;
	}
	
	private class OneToOneOwnedBySourceHelper<SRC, TRGT, SRCID, TRGTID, LEFTTABLE extends Table<LEFTTABLE>, RIGHTTABLE extends Table<RIGHTTABLE>> {
		
		/**
		 * Creates a {@link KeyMapping} between the left and right tables of a one-to-one relation.
		 * As a difference with {@link #createForeignKeyColumns(OneToOneRelation, Table, PrimaryKey, JoinColumnNamingStrategy, ForeignKeyNamingStrategy)}
		 * this method doesn't create a {@link ForeignKey} hence the result won't participate in the schema generation
		 * 
		 * @param oneToOne the one-to-one relation to get some metadata from
		 * @param leftTable the left table of the relation
		 * @param rightPrimaryKey the primary key of the right table
		 * @param joinColumnNamingStrategy the strategy to name the join columns
		 * @return a {@link KeyMapping} between the left and right tables
		 */
		protected KeyMapping<LEFTTABLE, RIGHTTABLE, TRGTID> createKeyMappingColumns(OneToOneRelation<SRC, TRGT, TRGTID> oneToOne,
																					LEFTTABLE leftTable,
																					PrimaryKey<RIGHTTABLE, TRGTID> rightPrimaryKey,
																					JoinColumnNamingStrategy joinColumnNamingStrategy) {
			
			Column<LEFTTABLE, TRGTID> providedColumn = (Column<LEFTTABLE, TRGTID>) oneToOne.getOwningColumn();
			// small check for incongruous reverse column definition: it can't be possible when key is composite
			if (providedColumn != null && rightPrimaryKey.isComposed()) {
				throw new UnsupportedOperationException("Can't map composite primary key " + rightPrimaryKey + " on single foreign key : " + providedColumn);
			}
			
			// priority 1: take user definition of the owning column
			KeyBuilder<LEFTTABLE, TRGTID> leftKeyBuilder = Key.from(leftTable);
			if (providedColumn == null) {
				String joinColumnName = oneToOne.getColumnName();
				if (joinColumnName != null) {
					Column<RIGHTTABLE, TRGTID> rightPKColumn = (Column<RIGHTTABLE, TRGTID>) first(rightPrimaryKey.getColumns());
					providedColumn = leftTable.addColumn(joinColumnName, rightPKColumn.getJavaType());
					leftKeyBuilder.addColumn(providedColumn);
				}
			} else {
				leftKeyBuilder.addColumn(providedColumn);
			}
			
			// priority 2: user didn't define the owning column, but we can guess it from the target accessor
			if (providedColumn == null) {
				AccessorDefinition accessorDefinition = AccessorDefinition.giveDefinition(oneToOne.getTargetProvider());
				rightPrimaryKey.getColumns().forEach(pkColumn -> {
					String effectiveLeftColumnName = joinColumnNamingStrategy.giveName(accessorDefinition, pkColumn);
					Column<LEFTTABLE, ?> foreignKeyColumn = leftTable.addColumn(effectiveLeftColumnName, pkColumn.getJavaType());
					leftKeyBuilder.addColumn(foreignKeyColumn);
				});
			}
			
			Key<LEFTTABLE, TRGTID> leftKey = leftKeyBuilder.build();
			
			// According to the nullable option, we specify the ddl schema option
			leftKey.getColumns().forEach(c -> ((Column) c).nullable(oneToOne.isNullable()));
			
			return new KeyMapping<>(leftKey, rightPrimaryKey);
		}
		
		protected ForeignKey<LEFTTABLE, RIGHTTABLE, TRGTID> createForeignKeyColumns(OneToOneRelation<SRC, TRGT, TRGTID> oneToOneRelation,
																					LEFTTABLE leftTable,
																					PrimaryKey<RIGHTTABLE, TRGTID> rightPrimaryKey,
																					JoinColumnNamingStrategy joinColumnNamingStrategy,
																					ForeignKeyNamingStrategy foreignKeyNamingStrategy
		) {
			KeyMapping<LEFTTABLE, RIGHTTABLE, TRGTID> keyMapping = createKeyMappingColumns(oneToOneRelation, leftTable, rightPrimaryKey, joinColumnNamingStrategy);
			
			String foreignKeyName = foreignKeyNamingStrategy.giveName(keyMapping, rightPrimaryKey);
			return leftTable.addForeignKey(foreignKeyName, keyMapping, rightPrimaryKey);
		}
		
		public void addUniqueConstraint(ForeignKey<LEFTTABLE, RIGHTTABLE, TRGTID> foreignKey, UniqueConstraintNamingStrategy uniqueConstraintNamingStrategy, ReadWritePropertyAccessPoint<SRC, TRGT> targetProvider) {
			Column<LEFTTABLE, ?> column = first(foreignKey.getColumns());
			String constraintName = uniqueConstraintNamingStrategy.giveName(targetProvider, column);
			column.getTable().addUniqueConstraint(constraintName, column);
		}
	}
	
	private class OneToOneOwnedByTargetHelper<SRC, TRGT, SRCID, TRGTID, LEFTTABLE extends Table<LEFTTABLE>, RIGHTTABLE extends Table<RIGHTTABLE>> {
		
		/**
		 * Creates a {@link KeyMapping} between the left and right tables of a one-to-one relation.
		 * As a difference with {@link #createForeignKeyColumns(OneToOneRelation, PrimaryKey, Table, JoinColumnNamingStrategy, ForeignKeyNamingStrategy)}
		 * this method doesn't create a {@link ForeignKey} hence the result won't participate in the schema generation
		 *
		 * @param oneToOneRelation the one-to-one relation to get some metadata from
		 * @param leftPrimaryKey the primary key of the left table
		 * @param rightTable the right table of the relation
		 * @param joinColumnNamingStrategy the strategy to name the join columns
		 * @return a {@link KeyMapping} between the left and right tables
		 */
		protected KeyMapping<RIGHTTABLE, LEFTTABLE, SRCID> createKeyMappingColumns(OneToOneRelation<SRC, TRGT, ?> oneToOneRelation,
																				   PrimaryKey<LEFTTABLE, SRCID> leftPrimaryKey,
																				   RIGHTTABLE rightTable,
																				   JoinColumnNamingStrategy joinColumnNamingStrategy) {
			// adding foreign key constraint
			KeyBuilder<RIGHTTABLE, SRCID> rightKeyBuilder = Key.from(rightTable);
			AccessorDefinition accessorDefinition = AccessorDefinition.giveDefinition(oneToOneRelation.getReverseAccessor().getAccessor());
			leftPrimaryKey.getColumns().forEach(column -> {
				String effectiveLeftColumnName = nullable(oneToOneRelation.getColumnName()).elseSet(() -> joinColumnNamingStrategy.giveName(accessorDefinition, column)).get();
				Column<RIGHTTABLE, ?> foreignKeyColumn = rightTable.addColumn(effectiveLeftColumnName, column.getJavaType());
				rightKeyBuilder.addColumn(foreignKeyColumn);
			});
			Key<RIGHTTABLE, SRCID> rightKey = rightKeyBuilder.build();
			
			// According to the nullable option, we specify the ddl schema option
			rightKey.getColumns().forEach(c -> ((Column) c).nullable(oneToOneRelation.isNullable()));
			
			return new KeyMapping<>(rightKey, leftPrimaryKey);
		}
		
		protected ForeignKey<RIGHTTABLE, LEFTTABLE, SRCID> createForeignKeyColumns(OneToOneRelation<SRC, TRGT, ?> oneToOneRelation,
																				   PrimaryKey<LEFTTABLE, SRCID> leftPrimaryKey,
																				   RIGHTTABLE rightTable,
																				   JoinColumnNamingStrategy joinColumnNamingStrategy,
																				   ForeignKeyNamingStrategy foreignKeyNamingStrategy) {
			
			Column<RIGHTTABLE, SRCID> reverseColumn = oneToOneRelation.getReverseColumn();
			// small to check for incongruous reverse column definition: it can't be possible when key is composite
			if (reverseColumn != null && leftPrimaryKey.isComposed()) {
				throw new UnsupportedOperationException("Can't map composite primary key " + leftPrimaryKey + " on single reverse foreign key : " + reverseColumn);
			}
			
			// priority 1: take user definition of reverse column
			KeyBuilder<RIGHTTABLE, SRCID> rightKeyBuilder = Key.from(rightTable);
			if (reverseColumn == null) {
				String reverseColumnName = oneToOneRelation.getReverseColumnName();
				if (reverseColumnName != null) {
					Column<LEFTTABLE, SRCID> leftPKColumn = (Column<LEFTTABLE, SRCID>) first(leftPrimaryKey.getColumns());
					reverseColumn = rightTable.addColumn(reverseColumnName, leftPKColumn.getJavaType());
					rightKeyBuilder.addColumn(reverseColumn);
				}
			} else {
				rightKeyBuilder.addColumn(reverseColumn);
			}
			
			// priority 2: user didn't define reverse column, but we can guess it from the reverse accessor
			if (reverseColumn == null && oneToOneRelation.getReverseAccessor() != null) {
				AccessorDefinition accessorDefinition = AccessorDefinition.giveDefinition(oneToOneRelation.getReverseAccessor().getAccessor());
				leftPrimaryKey.getColumns().forEach(pkColumn -> {
					String effectiveLeftColumnName = joinColumnNamingStrategy.giveName(accessorDefinition, pkColumn);
					Column<RIGHTTABLE, ?> column = rightTable.addColumn(effectiveLeftColumnName, pkColumn.getJavaType());
					rightKeyBuilder.addColumn(column);
				});
			}
			
			// According to the nullable option, we specify the ddl schema option
			Key<RIGHTTABLE, SRCID> rightKey = rightKeyBuilder.build();
			if (oneToOneRelation.isNullable()) {
				rightKey.getColumns().forEach(c -> ((Column) c).nullable(true));
			}
			
			String foreignKeyName = foreignKeyNamingStrategy.giveName(rightKey, leftPrimaryKey);
			return rightTable.addForeignKey(foreignKeyName, rightKey, leftPrimaryKey);
		}
		
		public void addUniqueConstraint(KeyMapping<RIGHTTABLE, LEFTTABLE, SRCID> foreignKey, UniqueConstraintNamingStrategy uniqueConstraintNamingStrategy, ReadWritePropertyAccessPoint<TRGT, SRC> mappedByAccessor) {
			Column<RIGHTTABLE, ?> column = first(foreignKey.getColumns());
			String constraintName = uniqueConstraintNamingStrategy.giveName(mappedByAccessor, column);
			column.getTable().addUniqueConstraint(constraintName, column);
		}
	}
}
