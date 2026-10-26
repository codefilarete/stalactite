package org.codefilarete.stalactite.engine.runtime.tableperclass;

import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.sql.DataSource;

import org.codefilarete.stalactite.dsl.PolymorphismPolicy;
import org.codefilarete.stalactite.dsl.embeddable.FluentEmbeddableMappingBuilder;
import org.codefilarete.stalactite.dsl.entity.FluentEntityMappingBuilder;
import org.codefilarete.stalactite.engine.EntityPersister;
import org.codefilarete.stalactite.engine.PartialRepresentation;
import org.codefilarete.stalactite.engine.PersistenceContext;
import org.codefilarete.stalactite.engine.configurer.resolver.AggregateResolver;
import org.codefilarete.stalactite.engine.model.AbstractVehicle;
import org.codefilarete.stalactite.engine.model.Car;
import org.codefilarete.stalactite.engine.model.City;
import org.codefilarete.stalactite.engine.model.Color;
import org.codefilarete.stalactite.engine.model.Country;
import org.codefilarete.stalactite.engine.model.Language;
import org.codefilarete.stalactite.engine.model.Person;
import org.codefilarete.stalactite.engine.model.Realm;
import org.codefilarete.stalactite.engine.model.Republic;
import org.codefilarete.stalactite.engine.model.Street;
import org.codefilarete.stalactite.engine.model.Timestamp;
import org.codefilarete.stalactite.engine.model.Town;
import org.codefilarete.stalactite.engine.model.Truck;
import org.codefilarete.stalactite.engine.model.Vehicle;
import org.codefilarete.stalactite.engine.model.Village;
import org.codefilarete.stalactite.engine.runtime.test.UseCase;
import org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation;
import org.codefilarete.stalactite.id.AbstractIdentifier;
import org.codefilarete.stalactite.id.Identifier;
import org.codefilarete.stalactite.id.PersistableIdentifier;
import org.codefilarete.stalactite.id.StatefulIdentifier;
import org.codefilarete.stalactite.id.StatefulIdentifierAlreadyAssignedIdentifierPolicy;
import org.codefilarete.stalactite.sql.Dialect;
import org.codefilarete.stalactite.sql.ddl.DDLDeployer;
import org.codefilarete.stalactite.sql.hsqldb.HSQLDBDialectBuilder;
import org.codefilarete.stalactite.sql.hsqldb.test.HSQLDBInMemoryDataSource;
import org.codefilarete.stalactite.sql.result.Accumulators;
import org.codefilarete.stalactite.sql.statement.binder.LambdaParameterBinder;
import org.codefilarete.stalactite.sql.statement.binder.NullAwareParameterBinder;
import org.codefilarete.tool.collection.Arrays;
import org.codefilarete.tool.collection.Iterables;
import org.codefilarete.tool.collection.KeepOrderSet;
import org.codefilarete.tool.collection.Maps;
import org.codefilarete.tool.function.Functions;
import org.codefilarete.trace.ObjectPrinterBuilder;
import org.codefilarete.trace.ObjectPrinterBuilder.ObjectPrinter;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.codefilarete.stalactite.dsl.FluentMappings.embeddableBuilder;
import static org.codefilarete.stalactite.dsl.FluentMappings.entityBuilder;
import static org.codefilarete.stalactite.dsl.FluentMappings.subentityBuilder;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Polymorphism.TABLE_PER_CLASS;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.Fetch.JOIN;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.Fetch.SEPARATE_QUERY;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.RelationOwnership.BY_ASSOCIATION_TABLE;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.RelationOwnership.BY_SOURCE;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.RelationOwnership.BY_TARGET;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.Type.MANY_TO_MANY;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.Type.MANY_TO_ONE;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.Type.ONE_TO_MANY;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.Type.ONE_TO_ONE;
import static org.codefilarete.stalactite.id.Identifier.LONG_TYPE;
import static org.codefilarete.stalactite.id.Identifier.identifierBinder;
import static org.codefilarete.stalactite.id.StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED;
import static org.codefilarete.stalactite.sql.statement.binder.DefaultParameterBinders.INTEGER_PRIMITIVE_BINDER;
import static org.codefilarete.stalactite.sql.statement.binder.DefaultParameterBinders.LONG_PRIMITIVE_BINDER;
import static org.codefilarete.tool.function.Functions.chain;

class TablePerClassPolymorphismReaderTest {
	
	private static final Dialect DIALECT = HSQLDBDialectBuilder.defaultHSQLDBDialect();
	private final DataSource dataSource = new HSQLDBInMemoryDataSource();
	
	@BeforeAll
	static void initBinders() {
		// binder creation for our identifier
		DIALECT.getColumnBinderRegistry().register((Class) Identifier.class, identifierBinder(LONG_PRIMITIVE_BINDER));
		DIALECT.getSqlTypeRegistry().put(Identifier.class, "int");
		DIALECT.getColumnBinderRegistry().register(Color.class, new NullAwareParameterBinder<>(new LambdaParameterBinder<>(INTEGER_PRIMITIVE_BINDER, Color::new, Color::getRgb)));
		DIALECT.getSqlTypeRegistry().put(Color.class, "int");
	}
	
	
	@Nested
	class OneToOne {
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_SOURCE, fetch = JOIN))
		void oneToTablePerClassOne() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapOneToOne(Person::getVehicle, vehicleConfiguration)
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(17));
			person.setVehicle(car);
			personPersister.insert(person);
			
			Person loadedPerson = personPersister.select(person.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Vehicle> vehiclePrinter = new ObjectPrinterBuilder<Vehicle>()
					.addProperty(Vehicle::getId)
					.addProperty(Vehicle::getClass)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getId)
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getVehicle)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Vehicle.class, vehiclePrinter::toString)
					.build();
			
			assertThat(loadedPerson)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_SOURCE, fetch = SEPARATE_QUERY))
		void oneToTablePerClassOne_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapOneToOne(Person::getVehicle, vehicleConfiguration)
					.fetchSeparately()
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(17));
			person.setVehicle(car);
			personPersister.insert(person);
			
			Person loadedPerson = personPersister.select(person.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Vehicle> vehiclePrinter = new ObjectPrinterBuilder<Vehicle>()
					.addProperty(Vehicle::getId)
					.addProperty(Vehicle::getClass)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getId)
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getVehicle)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Vehicle.class, vehiclePrinter::toString)
					.build();
			
			assertThat(loadedPerson)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = JOIN))
		void oneToTablePerClassOne_ownedByTarget() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapOneToOne(Person::getVehicle, vehicleConfiguration)
					.mappedBy(Vehicle::getOwner)
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(17));
			person.setVehicle(car);
			car.setOwner(person);
			personPersister.insert(person);
			
			Person loadedPerson = personPersister.select(person.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion
			ObjectPrinter<Person> personIdPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getId)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Vehicle> vehiclePrinter = new ObjectPrinterBuilder<Vehicle>()
					.addProperty(Vehicle::getId)
					.addProperty(Vehicle::getClass)
					.addProperty(Vehicle::getOwner)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Person.class, personIdPrinter::toString)
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getId)
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getVehicle)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Vehicle.class, vehiclePrinter::toString)
					.build();
			
			assertThat(loadedPerson)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = SEPARATE_QUERY))
		void oneToTablePerClassOne_ownedByTarget_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapOneToOne(Person::getVehicle, vehicleConfiguration)
					.mappedBy(Vehicle::getOwner)
					.fetchSeparately()
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(17));
			person.setVehicle(car);
			car.setOwner(person);
			personPersister.insert(person);
			
			Person loadedPerson = personPersister.select(person.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion
			ObjectPrinter<Person> personIdPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getId)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Vehicle> vehiclePrinter = new ObjectPrinterBuilder<Vehicle>()
					.addProperty(Vehicle::getId)
					.addProperty(Vehicle::getClass)
					.addProperty(Vehicle::getOwner)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Person.class, personIdPrinter::toString)
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getId)
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getVehicle)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Vehicle.class, vehiclePrinter::toString)
					.build();
			
			assertThat(loadedPerson)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_SOURCE, fetch = JOIN))
		void tablePerClassOneToOne() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personConfiguration = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							)
							.mapOneToOne(Vehicle::getOwner, personConfiguration);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Vehicle, Identifier<Long>> vehiclePersister = testInstance.resolve(vehicleConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person1 = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(42));
			car.setOwner(person1);
			Person person2 = new Person(2);
			Truck truck = new Truck(17L);
			truck.setColor(new Color(17));
			truck.setOwner(person2);
			vehiclePersister.insert(car, truck);
			
			Set<Vehicle> loadedVehicles = vehiclePersister.select(car.getId(), truck.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getId)
					.addProperty(Person::getTimestamp)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Vehicle> vehiclePrinter = new ObjectPrinterBuilder<Vehicle>()
					.addProperty(Vehicle::getId)
					.addProperty(Vehicle::getClass)
					.addProperty(Vehicle::getOwner)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Person.class, personPrinter::toString)
					.build();
			
			Map<Identifier<Long>, Vehicle> loadedVehiclesPerId = Iterables.map(loadedVehicles, Vehicle::getId);
			
			Vehicle loadedCar = loadedVehiclesPerId.get(car.getId());
			assertThat(loadedCar)
					.usingComparator(Comparator.comparing(vehiclePrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Vehicle.class, vehiclePrinter))
					.isEqualTo(car);
			
			Vehicle loadedTruck = loadedVehiclesPerId.get(truck.getId());
			assertThat(loadedTruck)
					.usingComparator(Comparator.comparing(vehiclePrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Vehicle.class, vehiclePrinter))
					.isEqualTo(truck);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_SOURCE, fetch = SEPARATE_QUERY))
		void tablePerClassOneToOne_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personConfiguration = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							)
							.mapOneToOne(Vehicle::getOwner, personConfiguration)
								.fetchSeparately();
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Vehicle, Identifier<Long>> vehiclePersister = testInstance.resolve(vehicleConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person1 = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(42));
			car.setOwner(person1);
			Person person2 = new Person(2);
			Truck truck = new Truck(17L);
			truck.setColor(new Color(17));
			truck.setOwner(person2);
			vehiclePersister.insert(car, truck);
			
			Set<Vehicle> loadedVehicles = vehiclePersister.select(car.getId(), truck.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getId)
					.addProperty(Person::getTimestamp)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Vehicle> vehiclePrinter = new ObjectPrinterBuilder<Vehicle>()
					.addProperty(Vehicle::getId)
					.addProperty(Vehicle::getClass)
					.addProperty(Vehicle::getOwner)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Person.class, personPrinter::toString)
					.build();
			
			Map<Identifier<Long>, Vehicle> loadedVehiclesPerId = Iterables.map(loadedVehicles, Vehicle::getId);
			
			Vehicle loadedCar = loadedVehiclesPerId.get(car.getId());
			assertThat(loadedCar)
					.usingComparator(Comparator.comparing(vehiclePrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Vehicle.class, vehiclePrinter))
					.isEqualTo(car);
			
			Vehicle loadedTruck = loadedVehiclesPerId.get(truck.getId());
			assertThat(loadedTruck)
					.usingComparator(Comparator.comparing(vehiclePrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Vehicle.class, vehiclePrinter))
					.isEqualTo(truck);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = JOIN))
		void tablePerClassOneToOne_ownedByTarget() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personConfiguration = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							)
							.mapOneToOne(Vehicle::getOwner, personConfiguration)
								.mappedBy(Person::getVehicle);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Vehicle, Identifier<Long>> vehiclePersister = testInstance.resolve(vehicleConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person1 = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(42));
			car.setOwner(person1);
			Person person2 = new Person(2);
			Truck truck = new Truck(17L);
			truck.setColor(new Color(17));
			truck.setOwner(person2);
			vehiclePersister.insert(car, truck);
			
			Set<Vehicle> loadedVehicles = vehiclePersister.select(car.getId(), truck.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getId)
					.addProperty(Person::getTimestamp)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Vehicle> vehiclePrinter = new ObjectPrinterBuilder<Vehicle>()
					.addProperty(Vehicle::getId)
					.addProperty(Vehicle::getClass)
					.addProperty(Vehicle::getOwner)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Person.class, personPrinter::toString)
					.build();
			
			Map<Identifier<Long>, Vehicle> loadedVehiclesPerId = Iterables.map(loadedVehicles, Vehicle::getId);
			
			Vehicle loadedCar = loadedVehiclesPerId.get(car.getId());
			assertThat(loadedCar)
					.usingComparator(Comparator.comparing(vehiclePrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Vehicle.class, vehiclePrinter))
					.isEqualTo(car);
			
			Vehicle loadedTruck = loadedVehiclesPerId.get(truck.getId());
			assertThat(loadedTruck)
					.usingComparator(Comparator.comparing(vehiclePrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Vehicle.class, vehiclePrinter))
					.isEqualTo(truck);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = SEPARATE_QUERY))
		void tablePerClassOneToOne_ownedByTarget_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personConfiguration = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							)
							.mapOneToOne(Vehicle::getOwner, personConfiguration)
								.mappedBy(Person::getVehicle)
								.fetchSeparately();
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Vehicle, Identifier<Long>> vehiclePersister = testInstance.resolve(vehicleConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person1 = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(42));
			car.setOwner(person1);
			Person person2 = new Person(2);
			Truck truck = new Truck(17L);
			truck.setColor(new Color(17));
			truck.setOwner(person2);
			vehiclePersister.insert(car, truck);
			
			Set<Vehicle> loadedVehicles = vehiclePersister.select(car.getId(), truck.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getId)
					.addProperty(Person::getTimestamp)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Vehicle> vehiclePrinter = new ObjectPrinterBuilder<Vehicle>()
					.addProperty(Vehicle::getId)
					.addProperty(Vehicle::getClass)
					.addProperty(Vehicle::getOwner)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Person.class, personPrinter::toString)
					.build();
			
			Map<Identifier<Long>, Vehicle> loadedVehiclesPerId = Iterables.map(loadedVehicles, Vehicle::getId);
			
			Vehicle loadedCar = loadedVehiclesPerId.get(car.getId());
			assertThat(loadedCar)
					.usingComparator(Comparator.comparing(vehiclePrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Vehicle.class, vehiclePrinter))
					.isEqualTo(car);
			
			Vehicle loadedTruck = loadedVehiclesPerId.get(truck.getId());
			assertThat(loadedTruck)
					.usingComparator(Comparator.comparing(vehiclePrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Vehicle.class, vehiclePrinter))
					.isEqualTo(truck);
		}
	}
	
	@Nested
	class OneToMany {
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = JOIN))
		void oneToTablePerClassMany() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							);
			
			Comparator<AbstractVehicle> vehicleComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapOneToMany(Person::getVehicles, vehicleConfiguration)
						.initializeWith(() -> new TreeSet<>(vehicleComparator))    // only for test stability
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(42));
			Truck truck = new Truck(17L);
			person.setVehicles(Arrays.asTreeSet(vehicleComparator, car, truck));
			
			personPersister.insert(person);
			
			Person loadedPerson = personPersister.select(person.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<AbstractVehicle> vehiclePrinter = new ObjectPrinterBuilder<AbstractVehicle>()
					.addProperty(AbstractVehicle::getId)
					.addProperty(Vehicle::getColor)
					.withPrinter(Identifier.class, Functions.chain(Identifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getVehicles, AbstractVehicle.class)
					.withPrinter(Vehicle.class, vehiclePrinter::toString)
					.build();
			
			assertThat(loadedPerson)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = SEPARATE_QUERY))
		void oneToTablePerClassMany_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							);
			
			Comparator<AbstractVehicle> vehicleComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapOneToMany(Person::getVehicles, vehicleConfiguration)
						.fetchSeparately()
						.initializeWith(() -> new TreeSet<>(vehicleComparator))    // only for test stability
						.reverselySetBy(AbstractVehicle::setOwner)
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(42));
			Truck truck = new Truck(17L);
			person.setVehicles(Arrays.asTreeSet(vehicleComparator, car, truck));
			
			personPersister.insert(person);
			
			Person loadedPerson = personPersister.select(person.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<AbstractVehicle> vehiclePrinter = new ObjectPrinterBuilder<AbstractVehicle>()
					.addProperty(AbstractVehicle::getId)
					.addProperty(Vehicle::getColor)
					.withPrinter(Identifier.class, Functions.chain(Identifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getVehicles, AbstractVehicle.class)
					.withPrinter(Vehicle.class, vehiclePrinter::toString)
					.build();
			
			assertThat(loadedPerson)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person);
			assertThat(loadedPerson.getVehicles()).extracting(chain(AbstractVehicle::getOwner, Person::getId, StatefulIdentifier::getDelegate))
					.containsOnly(loadedPerson.getId().getDelegate());
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = JOIN))
		void oneToTablePerClassMany_indexed() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapOneToMany(Person::getVehicles, vehicleConfiguration)
						.indexed()
						.initializeWith(KeepOrderSet::new)    // only for test stability
						.reverselySetBy(AbstractVehicle::setOwner)
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(42));
			Truck truck = new Truck(17L);
			List<Vehicle> vehicles = Arrays.asList(car, truck);
			Collections.shuffle(vehicles);    // we shuffle to check that order is important
			KeepOrderSet<Vehicle> treeSet = new KeepOrderSet<>(vehicles);
			person.setVehicles(treeSet);
			
			personPersister.insert(person);
			
			Person loadedPerson = personPersister.select(person.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<AbstractVehicle> vehiclePrinter = new ObjectPrinterBuilder<AbstractVehicle>()
					.addProperty(AbstractVehicle::getId)
					.addProperty(Vehicle::getColor)
					.withPrinter(Identifier.class, Functions.chain(Identifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getVehicles, AbstractVehicle.class)
					.withPrinter(Vehicle.class, vehiclePrinter::toString)
					.build();
			
			assertThat(loadedPerson)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person);
			assertThat(loadedPerson.getVehicles()).extracting(chain(AbstractVehicle::getOwner, Person::getId, StatefulIdentifier::getDelegate))
					.containsOnly(loadedPerson.getId().getDelegate());
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = JOIN))
		void oneToTablePerClassMany_indexed_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapOneToMany(Person::getVehicles, vehicleConfiguration)
						.indexed()
						.fetchSeparately()
						.initializeWith(KeepOrderSet::new)    // only for test stability
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(42));
			Truck truck = new Truck(17L);
			List<Vehicle> vehicles = Arrays.asList(car, truck);
			Collections.shuffle(vehicles);    // we shuffle to check that order is important
			KeepOrderSet<Vehicle> treeSet = new KeepOrderSet<>(vehicles);
			person.setVehicles(treeSet);
			
			personPersister.insert(person);
			
			Person loadedPerson = personPersister.select(person.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<AbstractVehicle> vehiclePrinter = new ObjectPrinterBuilder<AbstractVehicle>()
					.addProperty(AbstractVehicle::getId)
					.addProperty(Vehicle::getColor)
					.withPrinter(Identifier.class, Functions.chain(Identifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getVehicles, AbstractVehicle.class)
					.withPrinter(Vehicle.class, vehiclePrinter::toString)
					.build();
			
			assertThat(loadedPerson)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = JOIN))
		void oneToTablePerClassMany_ownedByTarget() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							);
			
			Comparator<AbstractVehicle> vehicleComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapOneToMany(Person::getVehicles, vehicleConfiguration)
						.mappedBy(AbstractVehicle::getOwner)
						.initializeWith(() -> new TreeSet<>(vehicleComparator))    // only for test stability
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person1 = new Person(1);
			Car car1 = new Car(142L);
			car1.setColor(new Color(42));
			Truck truck1 = new Truck(117L);
			person1.takeVehicles(Arrays.asTreeSet(vehicleComparator, car1, truck1));
			Person person2 = new Person(2);
			Car car2 = new Car(242L);
			car2.setColor(new Color(42));
			Truck truck2 = new Truck(217L);
			person2.takeVehicles(Arrays.asTreeSet(vehicleComparator, car2, truck2));
			
			personPersister.insert(person1, person2);
			
			Set<Person> loadedPersons = personPersister.select(person1.getId(), person2.getId());
			Map<Identifier<Long>, Person> loadedPersonsPerId = Iterables.map(loadedPersons, Person::getId);
			Person loadedPerson1 = loadedPersonsPerId.get(person1.getId());
			Person loadedPerson2 = loadedPersonsPerId.get(person2.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Person> personIdPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getId)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Vehicle> vehiclePrinter = new ObjectPrinterBuilder<Vehicle>()
					.addProperty(Vehicle::getId)
					.addProperty(Vehicle::getClass)
					.addProperty(Vehicle::getOwner)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Person.class, personIdPrinter::toString)
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getVehicles, AbstractVehicle.class)
					.withPrinter(Vehicle.class, vehiclePrinter::toString)
					.build();
			
			assertThat(loadedPerson1)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person1);
			
			assertThat(loadedPerson2)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person2);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = SEPARATE_QUERY))
		void oneToTablePerClassMany_ownedByTarget_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							);
			
			Comparator<AbstractVehicle> vehicleComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapOneToMany(Person::getVehicles, vehicleConfiguration)
						.mappedBy(AbstractVehicle::getOwner)
						.fetchSeparately()
						.initializeWith(() -> new TreeSet<>(vehicleComparator))    // only for test stability
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person1 = new Person(1);
			Car car1 = new Car(142L);
			car1.setColor(new Color(42));
			Truck truck1 = new Truck(117L);
			person1.takeVehicles(Arrays.asTreeSet(vehicleComparator, car1, truck1));
			Person person2 = new Person(2);
			Car car2 = new Car(242L);
			car2.setColor(new Color(42));
			Truck truck2 = new Truck(217L);
			person2.takeVehicles(Arrays.asTreeSet(vehicleComparator, car2, truck2));
			
			personPersister.insert(person1, person2);
			
			Set<Person> loadedPersons = personPersister.select(person1.getId(), person2.getId());
			Map<Identifier<Long>, Person> loadedPersonsPerId = Iterables.map(loadedPersons, Person::getId);
			Person loadedPerson1 = loadedPersonsPerId.get(person1.getId());
			Person loadedPerson2 = loadedPersonsPerId.get(person2.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Person> personIdPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getId)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Vehicle> vehiclePrinter = new ObjectPrinterBuilder<Vehicle>()
					.addProperty(Vehicle::getId)
					.addProperty(Vehicle::getClass)
					.addProperty(Vehicle::getOwner)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Person.class, personIdPrinter::toString)
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getVehicles, AbstractVehicle.class)
					.withPrinter(Vehicle.class, vehiclePrinter::toString)
					.build();
			
			assertThat(loadedPerson1)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person1);
			
			assertThat(loadedPerson2)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person2);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = JOIN))
		void oneToTablePerClassMany_ownedByTarget_indexed() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapOneToMany(Person::getVehicles, vehicleConfiguration)
						.mappedBy(AbstractVehicle::getOwner)
						.indexed()
						.initializeWith(KeepOrderSet::new)
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(42));
			Truck truck = new Truck(17L);
			List<Vehicle> vehicles = Arrays.asList(car, truck);
			Collections.shuffle(vehicles);    // we shuffle to check that order is important
			KeepOrderSet<Vehicle> treeSet = new KeepOrderSet<>(vehicles);
			person.setVehicles(treeSet);
			
			personPersister.insert(person);
			
			Person loadedPerson = personPersister.select(person.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<AbstractVehicle> vehiclePrinter = new ObjectPrinterBuilder<AbstractVehicle>()
					.addProperty(AbstractVehicle::getId)
					.addProperty(Vehicle::getColor)
					.withPrinter(Identifier.class, Functions.chain(Identifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getVehicles, AbstractVehicle.class)
					.withPrinter(Vehicle.class, vehiclePrinter::toString)
					.build();
			
			assertThat(loadedPerson)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person);
			assertThat(loadedPerson.getVehicles()).extracting(chain(AbstractVehicle::getOwner, Person::getId, StatefulIdentifier::getDelegate))
					.containsOnly(loadedPerson.getId().getDelegate());
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = SEPARATE_QUERY))
		void oneToTablePerClassMany_ownedByTarget_indexed_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Vehicle, Identifier<Long>> vehicleConfiguration =
					entityBuilder(Vehicle.class, LONG_TYPE)
							.mapKey(Vehicle::getId, ALREADY_ASSIGNED)
							.map(Vehicle::getColor)
							.mapPolymorphism(PolymorphismPolicy.<Vehicle>tablePerClass()
									.addSubClass(subentityBuilder(Truck.class), "TRUCK")
									.addSubClass(subentityBuilder(Car.class), "CAR")
							);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapOneToMany(Person::getVehicles, vehicleConfiguration)
						.mappedBy(AbstractVehicle::getOwner)
						.indexed()
						.initializeWith(KeepOrderSet::new)
						.fetchSeparately()
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Person person = new Person(1);
			Car car = new Car(42L);
			car.setColor(new Color(42));
			Truck truck = new Truck(17L);
			List<Vehicle> vehicles = Arrays.asList(car, truck);
			Collections.shuffle(vehicles);    // we shuffle to check that order is important
			KeepOrderSet<Vehicle> treeSet = new KeepOrderSet<>(vehicles);
			person.setVehicles(treeSet);
			
			personPersister.insert(person);
			
			Person loadedPerson = personPersister.select(person.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<AbstractVehicle> vehiclePrinter = new ObjectPrinterBuilder<AbstractVehicle>()
					.addProperty(AbstractVehicle::getId)
					.addProperty(Vehicle::getColor)
					.withPrinter(Identifier.class, Functions.chain(Identifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getVehicles, AbstractVehicle.class)
					.withPrinter(Vehicle.class, vehiclePrinter::toString)
					.build();
			
			assertThat(loadedPerson)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person);
			assertThat(loadedPerson.getVehicles()).extracting(chain(AbstractVehicle::getOwner, Person::getId, StatefulIdentifier::getDelegate))
					.containsOnly(loadedPerson.getId().getDelegate());
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = JOIN))
		void tablePerClassOneToMany() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			Comparator<Street> streetComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Street, Identifier<Long>> streetBuilder = entityBuilder(Street.class, LONG_TYPE)
					.mapKey(Street::getId, ALREADY_ASSIGNED)
					.map(Street::getName);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					)
					.mapOneToMany(City::getStreets, streetBuilder)
						.initializeWith(() -> new TreeSet<>(streetComparator))    // only for test stability
					;
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Street street1 = new Street(1);
			street1.setName("Street 1");
			Street street2 = new Street(2);
			street2.setName("Street 2");
			grenoble.setStreets(Arrays.asTreeSet(streetComparator, street1, street2));
			
			Street street3 = new Street(3);
			street3.setName("Street 3");
			lyon.setStreets(Arrays.asTreeSet(streetComparator, street3));
			
			Street street4 = new Street(4);
			street4.setName("Street 4");
			Street street5 = new Street(5);
			street5.setName("Street 5");
			Street street6 = new Street(6);
			street6.setName("Street 6");
			paris.setStreets(Arrays.asTreeSet(streetComparator, street4, street5, street6));
			
			cityPersister.insert(grenoble, lyon, paris);
			
			Set<City> loadedCities = cityPersister.select(grenoble.getId(), lyon.getId(), paris.getId());
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(paris.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Street> streetPrinter = new ObjectPrinterBuilder<Street>()
					.addProperty(Street::getName)
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getStreets, Street.class)
					.withPrinter(AbstractIdentifier.class, chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Street.class, streetPrinter::toString)
					.build();
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(paris);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = SEPARATE_QUERY))
		void tablePerClassOneToMany_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			Comparator<Street> streetComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Street, Identifier<Long>> streetBuilder = entityBuilder(Street.class, LONG_TYPE)
					.mapKey(Street::getId, ALREADY_ASSIGNED)
					.map(Street::getName);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					)
					.mapOneToMany(City::getStreets, streetBuilder)
						.initializeWith(() -> new TreeSet<>(streetComparator))    // only for test stability
						.fetchSeparately()
					;
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Street street1 = new Street(1);
			street1.setName("Street 1");
			Street street2 = new Street(2);
			street2.setName("Street 2");
			grenoble.setStreets(Arrays.asTreeSet(streetComparator, street1, street2));
			
			Street street3 = new Street(3);
			street3.setName("Street 3");
			lyon.setStreets(Arrays.asTreeSet(streetComparator, street3));
			
			Street street4 = new Street(4);
			street4.setName("Street 4");
			Street street5 = new Street(5);
			street5.setName("Street 5");
			Street street6 = new Street(6);
			street6.setName("Street 6");
			paris.setStreets(Arrays.asTreeSet(streetComparator, street4, street5, street6));
			
			cityPersister.insert(grenoble, lyon, paris);
			
			Set<City> loadedCities = cityPersister.select(grenoble.getId(), lyon.getId(), paris.getId());
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(paris.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Street> streetPrinter = new ObjectPrinterBuilder<Street>()
					.addProperty(Street::getName)
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getStreets, Street.class)
					.withPrinter(AbstractIdentifier.class, chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Street.class, streetPrinter::toString)
					.build();
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(paris);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = SEPARATE_QUERY))
		void tablePerClassOneToMany_indexed() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEntityMappingBuilder<Street, Identifier<Long>> streetBuilder = entityBuilder(Street.class, LONG_TYPE)
					.mapKey(Street::getId, ALREADY_ASSIGNED)
					.map(Street::getName);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					)
					.mapOneToMany(City::getStreets, streetBuilder)
						.initializeWith(KeepOrderSet::new)
						.indexed()
					;
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Street street1 = new Street(1);
			street1.setName("Street 1");
			Street street2 = new Street(2);
			street2.setName("Street 2");
			List<Street> streets1 = Arrays.asList(street1, street2);
			Collections.shuffle(streets1);
			grenoble.setStreets(new KeepOrderSet<>(streets1));
			
			Street street3 = new Street(3);
			street3.setName("Street 3");
			List<Street> streets2 = Arrays.asList(street3);
			Collections.shuffle(streets2);
			lyon.setStreets(new KeepOrderSet<>(streets2));
			
			Street street4 = new Street(4);
			street4.setName("Street 4");
			Street street5 = new Street(5);
			street5.setName("Street 5");
			Street street6 = new Street(6);
			street6.setName("Street 6");
			List<Street> streets3 = Arrays.asList(street4, street5, street6);
			Collections.shuffle(streets3);
			paris.setStreets(new KeepOrderSet<>(streets3));
			
			cityPersister.insert(grenoble, lyon, paris);
			
			Set<City> loadedCities = cityPersister.select(grenoble.getId(), lyon.getId(), paris.getId());
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(paris.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Street> streetPrinter = new ObjectPrinterBuilder<Street>()
					.addProperty(Street::getName)
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getStreets, Street.class)
					.withPrinter(AbstractIdentifier.class, chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Street.class, streetPrinter::toString)
					.build();
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(paris);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = SEPARATE_QUERY))
		void tablePerClassOneToMany_indexed_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEntityMappingBuilder<Street, Identifier<Long>> streetBuilder = entityBuilder(Street.class, LONG_TYPE)
					.mapKey(Street::getId, ALREADY_ASSIGNED)
					.map(Street::getName);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					)
					.mapOneToMany(City::getStreets, streetBuilder)
						.initializeWith(KeepOrderSet::new)
						.indexed()
						.fetchSeparately()
					;
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Street street1 = new Street(1);
			street1.setName("Street 1");
			Street street2 = new Street(2);
			street2.setName("Street 2");
			List<Street> streets1 = Arrays.asList(street1, street2);
			Collections.shuffle(streets1);
			grenoble.setStreets(new KeepOrderSet<>(streets1));
			
			Street street3 = new Street(3);
			street3.setName("Street 3");
			List<Street> streets2 = Arrays.asList(street3);
			Collections.shuffle(streets2);
			lyon.setStreets(new KeepOrderSet<>(streets2));
			
			Street street4 = new Street(4);
			street4.setName("Street 4");
			Street street5 = new Street(5);
			street5.setName("Street 5");
			Street street6 = new Street(6);
			street6.setName("Street 6");
			List<Street> streets3 = Arrays.asList(street4, street5, street6);
			Collections.shuffle(streets3);
			paris.setStreets(new KeepOrderSet<>(streets3));
			
			cityPersister.insert(grenoble, lyon, paris);
			
			Set<City> loadedCities = cityPersister.select(grenoble.getId(), lyon.getId(), paris.getId());
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(paris.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Street> streetPrinter = new ObjectPrinterBuilder<Street>()
					.addProperty(Street::getName)
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getStreets, Street.class)
					.withPrinter(AbstractIdentifier.class, chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Street.class, streetPrinter::toString)
					.build();
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(paris);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = JOIN))
		void tablePerClassOneToMany_ownedByTarget() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			Comparator<Street> streetComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Street, Identifier<Long>> streetBuilder = entityBuilder(Street.class, LONG_TYPE)
					.mapKey(Street::getId, ALREADY_ASSIGNED)
					.map(Street::getName);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					)
					.mapOneToMany(City::getStreets, streetBuilder)
						.mappedBy(Street::getCity)
						.initializeWith(() -> new TreeSet<>(streetComparator))    // only for test stability
					;
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Street street1 = new Street(1);
			street1.setName("Street 1");
			Street street2 = new Street(2);
			street2.setName("Street 2");
			grenoble.addStreets(Arrays.asTreeSet(streetComparator, street1, street2));
			
			Street street3 = new Street(3);
			street3.setName("Street 3");
			lyon.addStreets(Arrays.asTreeSet(streetComparator, street3));
			
			Street street4 = new Street(4);
			street4.setName("Street 4");
			Street street5 = new Street(5);
			street5.setName("Street 5");
			Street street6 = new Street(6);
			street6.setName("Street 6");
			paris.addStreets(Arrays.asTreeSet(streetComparator, street4, street5, street6));
			
			cityPersister.insert(grenoble, lyon, paris);
			
			Set<City> loadedCities = cityPersister.select(grenoble.getId(), lyon.getId(), paris.getId());
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(paris.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion
			ObjectPrinter<City> cityIdPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Street> streetPrinter = new ObjectPrinterBuilder<Street>()
					.addProperty(Street::getName)
					.addProperty(Street::getCity)
					.withPrinter(City.class, cityIdPrinter::toString)
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getStreets, Street.class)
					.withPrinter(AbstractIdentifier.class, chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Street.class, streetPrinter::toString)
					.build();
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(paris);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = SEPARATE_QUERY))
		void tablePerClassOneToMany_ownedByTarget_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			Comparator<Street> streetComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Street, Identifier<Long>> streetBuilder = entityBuilder(Street.class, LONG_TYPE)
					.mapKey(Street::getId, ALREADY_ASSIGNED)
					.map(Street::getName);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					)
					.mapOneToMany(City::getStreets, streetBuilder)
						.mappedBy(Street::getCity)
						.initializeWith(() -> new TreeSet<>(streetComparator))    // only for test stability
						.fetchSeparately()
					;
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Street street1 = new Street(1);
			street1.setName("Street 1");
			Street street2 = new Street(2);
			street2.setName("Street 2");
			grenoble.addStreets(Arrays.asTreeSet(streetComparator, street1, street2));
			
			Street street3 = new Street(3);
			street3.setName("Street 3");
			lyon.addStreets(Arrays.asTreeSet(streetComparator, street3));
			
			Street street4 = new Street(4);
			street4.setName("Street 4");
			Street street5 = new Street(5);
			street5.setName("Street 5");
			Street street6 = new Street(6);
			street6.setName("Street 6");
			paris.addStreets(Arrays.asTreeSet(streetComparator, street4, street5, street6));
			
			cityPersister.insert(grenoble, lyon, paris);
			
			Set<City> loadedCities = cityPersister.select(grenoble.getId(), lyon.getId(), paris.getId());
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(paris.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion
			ObjectPrinter<City> cityIdPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Street> streetPrinter = new ObjectPrinterBuilder<Street>()
					.addProperty(Street::getName)
					.addProperty(Street::getCity)
					.withPrinter(City.class, cityIdPrinter::toString)
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getStreets, Street.class)
					.withPrinter(AbstractIdentifier.class, chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Street.class, streetPrinter::toString)
					.build();
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(paris);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = JOIN))
		void tablePerClassOneToMany_ownedByTarget_indexed() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			Comparator<Street> streetComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Street, Identifier<Long>> streetBuilder = entityBuilder(Street.class, LONG_TYPE)
					.mapKey(Street::getId, ALREADY_ASSIGNED)
					.map(Street::getName);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					)
					.mapOneToMany(City::getStreets, streetBuilder)
						.mappedBy(Street::getCity)
						.indexed()
						.initializeWith(KeepOrderSet::new)
					;
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Street street1 = new Street(1);
			street1.setName("Street 1");
			Street street2 = new Street(2);
			street2.setName("Street 2");
			List<Street> streets1 = Arrays.asList(street1, street2);
			Collections.shuffle(streets1);
			grenoble.addStreets(new KeepOrderSet<>(streets1));
			
			Street street3 = new Street(3);
			street3.setName("Street 3");
			List<Street> streets2 = Arrays.asList(street3);
			Collections.shuffle(streets2);
			lyon.addStreets(new KeepOrderSet<>(streets2));
			
			Street street4 = new Street(4);
			street4.setName("Street 4");
			Street street5 = new Street(5);
			street5.setName("Street 5");
			Street street6 = new Street(6);
			street6.setName("Street 6");
			List<Street> streets3 = Arrays.asList(street4, street5, street6);
			Collections.shuffle(streets3);
			paris.addStreets(new KeepOrderSet<>(streets3));
			
			cityPersister.insert(grenoble, lyon, paris);
			
			Set<City> loadedCities = cityPersister.select(grenoble.getId(), lyon.getId(), paris.getId());
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(paris.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion
			ObjectPrinter<City> cityIdPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Street> streetPrinter = new ObjectPrinterBuilder<Street>()
					.addProperty(Street::getName)
					.addProperty(Street::getCity)
					.withPrinter(City.class, cityIdPrinter::toString)
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getStreets, Street.class)
					.withPrinter(AbstractIdentifier.class, chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Street.class, streetPrinter::toString)
					.build();
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(paris);
		}
		
		@Test
		@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = SEPARATE_QUERY))
		void tablePerClassOneToMany_ownedByTarget_indexed_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			Comparator<Street> streetComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Street, Identifier<Long>> streetBuilder = entityBuilder(Street.class, LONG_TYPE)
					.mapKey(Street::getId, ALREADY_ASSIGNED)
					.map(Street::getName);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					)
					.mapOneToMany(City::getStreets, streetBuilder)
						.mappedBy(Street::getCity)
						.indexed()
						.initializeWith(KeepOrderSet::new)
						.fetchSeparately()
					;
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Street street1 = new Street(1);
			street1.setName("Street 1");
			Street street2 = new Street(2);
			street2.setName("Street 2");
			List<Street> streets1 = Arrays.asList(street1, street2);
			Collections.shuffle(streets1);
			grenoble.addStreets(new KeepOrderSet<>(streets1));
			
			Street street3 = new Street(3);
			street3.setName("Street 3");
			List<Street> streets2 = Arrays.asList(street3);
			Collections.shuffle(streets2);
			lyon.addStreets(new KeepOrderSet<>(streets2));
			
			Street street4 = new Street(4);
			street4.setName("Street 4");
			Street street5 = new Street(5);
			street5.setName("Street 5");
			Street street6 = new Street(6);
			street6.setName("Street 6");
			List<Street> streets3 = Arrays.asList(street4, street5, street6);
			Collections.shuffle(streets3);
			paris.addStreets(new KeepOrderSet<>(streets3));
			
			cityPersister.insert(grenoble, lyon, paris);
			
			Set<City> loadedCities = cityPersister.select(grenoble.getId(), lyon.getId(), paris.getId());
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(paris.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion
			ObjectPrinter<City> cityIdPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Street> streetPrinter = new ObjectPrinterBuilder<Street>()
					.addProperty(Street::getName)
					.addProperty(Street::getCity)
					.withPrinter(City.class, cityIdPrinter::toString)
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getStreets, Street.class)
					.withPrinter(AbstractIdentifier.class, chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Street.class, streetPrinter::toString)
					.build();
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(paris);
		}
	}
	
	@Nested
	class ManyToMany {
		
		@Test
		@UseCase(relation = @Relation(type = MANY_TO_MANY, polymorphism = TABLE_PER_CLASS, fetch = JOIN))
		void manyToTablePerClassMany() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					);
			
			Comparator<City> cityComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapManyToMany(Person::getResidences, cityConfiguration)
						.initializeWith(() -> new TreeSet<>(cityComparator))    // only for test stability
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Person person1 = new Person(1);
			Person person2 = new Person(2);
			
			person1.setResidences(Arrays.asTreeSet(cityComparator, grenoble, paris));
			person2.setResidences(Arrays.asTreeSet(cityComparator, lyon, paris));
			
			grenoble.setInhabitants(Arrays.asHashSet(person1));
			lyon.setInhabitants(Arrays.asHashSet(person2));
			paris.setInhabitants(Arrays.asHashSet(person1, person2));
			
			personPersister.insert(person1, person2);
			
			Set<Person> loadedPersons = personPersister.select(person1.getId(), person2.getId());
			Map<Identifier<Long>, Person> loadedPersonsPerId = Iterables.map(loadedPersons, Person::getId);
			Person loadedPerson1 = loadedPersonsPerId.get(person1.getId());
			Person loadedPerson2 = loadedPersonsPerId.get(person2.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<City> cityIdPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getResidences, City.class)
					.withPrinter(City.class, cityIdPrinter::toString)
					.build();
			
			assertThat(loadedPerson1)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person1);
			
			assertThat(loadedPerson2)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person2);
		}
		
		@Test
		@UseCase(relation = @Relation(type = MANY_TO_MANY, polymorphism = TABLE_PER_CLASS, fetch = JOIN))
		void manyToTablePerClassMany_indexed() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapManyToMany(Person::getResidences, cityConfiguration)
						.indexed()
						.initializeWith(KeepOrderSet::new)    // to be coherent with indexed nature of the relation
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Person person1 = new Person(1);
			Person person2 = new Person(2);
			
			List<City> cities1 = Arrays.asList(grenoble, paris);
			Collections.shuffle(cities1);
			person1.setResidences(new KeepOrderSet<>(cities1));
			List<City> cities2 = Arrays.asList(lyon, paris);
			Collections.shuffle(cities2);
			person2.setResidences(new KeepOrderSet<>(cities2));
			
			grenoble.setInhabitants(Arrays.asHashSet(person1));
			lyon.setInhabitants(Arrays.asHashSet(person2));
			paris.setInhabitants(Arrays.asHashSet(person1, person2));
			
			personPersister.insert(person1, person2);
			
			Set<Person> loadedPersons = personPersister.select(person1.getId(), person2.getId());
			Map<Identifier<Long>, Person> loadedPersonsPerId = Iterables.map(loadedPersons, Person::getId);
			Person loadedPerson1 = loadedPersonsPerId.get(person1.getId());
			Person loadedPerson2 = loadedPersonsPerId.get(person2.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<City> cityIdPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getResidences, City.class)
					.withPrinter(City.class, cityIdPrinter::toString)
					.build();
			
			assertThat(loadedPerson1)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person1);
			
			assertThat(loadedPerson2)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person2);
		}
		
		@Test
		@UseCase(relation = @Relation(type = MANY_TO_MANY, polymorphism = TABLE_PER_CLASS, fetch = SEPARATE_QUERY))
		void manyToTablePerClassMany_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					);
			
			Comparator<City> cityComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapManyToMany(Person::getResidences, cityConfiguration)
						.fetchSeparately()
						.initializeWith(() -> new TreeSet<>(cityComparator))    // only for test stability
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Person person1 = new Person(1);
			Person person2 = new Person(2);
			
			person1.setResidences(Arrays.asTreeSet(cityComparator, grenoble, paris));
			person2.setResidences(Arrays.asTreeSet(cityComparator, lyon, paris));
			
			grenoble.setInhabitants(Arrays.asHashSet(person1));
			lyon.setInhabitants(Arrays.asHashSet(person2));
			paris.setInhabitants(Arrays.asHashSet(person1, person2));
			
			personPersister.insert(person1, person2);
			
			Set<Person> loadedPersons = personPersister.select(person1.getId(), person2.getId());
			Map<Identifier<Long>, Person> loadedPersonsPerId = Iterables.map(loadedPersons, Person::getId);
			Person loadedPerson1 = loadedPersonsPerId.get(person1.getId());
			Person loadedPerson2 = loadedPersonsPerId.get(person2.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<City> cityIdPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getResidences, City.class)
					.withPrinter(City.class, cityIdPrinter::toString)
					.build();
			
			assertThat(loadedPerson1)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person1);
			
			assertThat(loadedPerson2)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person2);
		}
		
		@Test
		@UseCase(relation = @Relation(type = MANY_TO_MANY, polymorphism = TABLE_PER_CLASS, fetch = SEPARATE_QUERY))
		void manyToTablePerClassMany_indexed_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<Person> timestampedPersistentBeanMapping =
					embeddableBuilder(Person.class)
							.map(Person::getName)
							.embed(Person::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.mapManyToMany(Person::getResidences, cityConfiguration)
						.fetchSeparately()
						.indexed()
					.initializeWith(KeepOrderSet::new)    // to be coherent with indexed nature of the relation
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Person person1 = new Person(1);
			Person person2 = new Person(2);
			
			List<City> cities1 = Arrays.asList(grenoble, paris);
			Collections.shuffle(cities1);
			person1.setResidences(new KeepOrderSet<>(cities1));
			List<City> cities2 = Arrays.asList(lyon, paris);
			Collections.shuffle(cities2);
			person2.setResidences(new KeepOrderSet<>(cities2));
			
			grenoble.setInhabitants(Arrays.asHashSet(person1));
			lyon.setInhabitants(Arrays.asHashSet(person2));
			paris.setInhabitants(Arrays.asHashSet(person1, person2));
			
			personPersister.insert(person1, person2);
			
			Set<Person> loadedPersons = personPersister.select(person1.getId(), person2.getId());
			Map<Identifier<Long>, Person> loadedPersonsPerId = Iterables.map(loadedPersons, Person::getId);
			Person loadedPerson1 = loadedPersonsPerId.get(person1.getId());
			Person loadedPerson2 = loadedPersonsPerId.get(person2.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<City> cityIdPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
					.addProperty(Person::getName)
					.addProperty(Person::getTimestamp)
					.addProperty(Person::getResidences, City.class)
					.withPrinter(City.class, cityIdPrinter::toString)
					.build();
			
			assertThat(loadedPerson1)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person1);
			
			assertThat(loadedPerson2)
					.usingComparator(Comparator.comparing(personPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
					.isEqualTo(person2);
		}
		
		@Test
		@UseCase(relation = @Relation(type = MANY_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = JOIN))
		void tablePerClassManyToMany() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			Comparator<Language> languageComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Language, Identifier<Long>> languageBuilder = entityBuilder(Language.class, LONG_TYPE)
					.mapKey(Language::getId, ALREADY_ASSIGNED)
					.map(Language::getCode);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					)
					.mapManyToMany(City::getSpokenLanguages, languageBuilder)
						.initializeWith(() -> new TreeSet<>(languageComparator))    // only for test stability
					;
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Language language1 = new Language(1L, "FR");
			Language language2 = new Language(2L, "EN");
			grenoble.setSpokenLanguages(Arrays.asTreeSet(languageComparator, language1, language2));
			
			Language language3 = new Language(3L, "DE");
			lyon.setSpokenLanguages(Arrays.asTreeSet(languageComparator, language3));
			
			Language language4 = new Language(4L, "ES");
			Language language5 = new Language(5L, "IT");
			Language language6 = new Language(6L, "PT");
			paris.setSpokenLanguages(Arrays.asTreeSet(languageComparator, language4, language5, language6));
			
			cityPersister.insert(grenoble, lyon, paris);
			
			Set<City> loadedCities = cityPersister.select(grenoble.getId(), lyon.getId(), paris.getId());
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(paris.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Language> languagePrinter = new ObjectPrinterBuilder<Language>()
					.addProperty(Language::getCode)
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getSpokenLanguages, Language.class)
					.withPrinter(AbstractIdentifier.class, chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Language.class, languagePrinter::toString)
					.build();
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(paris);
		}
		
		@Test
		@UseCase(relation = @Relation(type = MANY_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = SEPARATE_QUERY))
		void tablePerClassManyToMany_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			Comparator<Language> languageComparator = Comparator.comparing(v -> v.getId().getDelegate());
			FluentEntityMappingBuilder<Language, Identifier<Long>> languageBuilder = entityBuilder(Language.class, LONG_TYPE)
					.mapKey(Language::getId, ALREADY_ASSIGNED)
					.map(Language::getCode);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					)
					.mapManyToMany(City::getSpokenLanguages, languageBuilder)
						.fetchSeparately()
						.initializeWith(() -> new TreeSet<>(languageComparator))    // only for test stability
					;
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Language language1 = new Language(1L, "FR");
			Language language2 = new Language(2L, "EN");
			grenoble.setSpokenLanguages(Arrays.asTreeSet(languageComparator, language1, language2));
			
			Language language3 = new Language(3L, "DE");
			lyon.setSpokenLanguages(Arrays.asTreeSet(languageComparator, language3));
			
			Language language4 = new Language(4L, "ES");
			Language language5 = new Language(5L, "IT");
			Language language6 = new Language(6L, "PT");
			paris.setSpokenLanguages(Arrays.asTreeSet(languageComparator, language4, language5, language6));
			
			cityPersister.insert(grenoble, lyon, paris);
			
			Set<City> loadedCities = cityPersister.select(grenoble.getId(), lyon.getId(), paris.getId());
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(paris.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Language> languagePrinter = new ObjectPrinterBuilder<Language>()
					.addProperty(Language::getCode)
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getSpokenLanguages, Language.class)
					.withPrinter(AbstractIdentifier.class, chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Language.class, languagePrinter::toString)
					.build();
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(paris);
		}
		
		@Test
		@UseCase(relation = @Relation(type = MANY_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = JOIN))
		void tablePerClassManyToMany_indexed() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEntityMappingBuilder<Language, Identifier<Long>> languageBuilder = entityBuilder(Language.class, LONG_TYPE)
					.mapKey(Language::getId, ALREADY_ASSIGNED)
					.map(Language::getCode);
			
			Comparator<City> cityComparator = Comparator.comparing(City::getName);
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					)
					.mapManyToMany(City::getSpokenLanguages, languageBuilder)
						.indexed()
						.initializeWith(KeepOrderSet::new)	// to be coherent with indexed nature of the relation
						.reverselySetBy(Language::addCity)
						.reverselyInitializeWith(() -> new TreeSet<>(cityComparator))	// only for test stability
					;
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Language fr = new Language(1L, "FR");
			Language en = new Language(2L, "EN");
			List<Language> languages1 = Arrays.asList(fr, en);
			Collections.shuffle(languages1);
			grenoble.setSpokenLanguages(new KeepOrderSet<>(languages1));
			
			Language es = new Language(3L, "ES");
			List<Language> languages2 = Arrays.asList(es);
			Collections.shuffle(languages2);
			lyon.setSpokenLanguages(new KeepOrderSet<>(languages2));
			
			List<Language> languages3 = Arrays.asList(fr, en, es);;
			Collections.shuffle(languages3);
			paris.setSpokenLanguages(new KeepOrderSet<>(languages3));
			
			cityPersister.insert(grenoble, lyon, paris);
			
			Set<City> loadedCities = cityPersister.select(grenoble.getId(), lyon.getId(), paris.getId());
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(paris.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion
			ObjectPrinter<City> cityIdPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getName)
					.build();
			ObjectPrinter<Language> languagePrinter = new ObjectPrinterBuilder<Language>()
					.addProperty(Language::getCode)
					.addProperty(Language::getCities, City.class)
					.withPrinter(City.class, cityIdPrinter::toString)
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getSpokenLanguages, Language.class)
					.withPrinter(AbstractIdentifier.class, chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Language.class, languagePrinter::toString)
					.build();
			
			// We comply with the reverselySetBy() contract by setting the cities of the languages to the cities that speak them
			languages1.forEach(l -> {
				if (l.getCities() == null) {
					l.setCities(new TreeSet<>(cityComparator));
				}
				l.addCity(grenoble);
			});
			languages2.forEach(l -> {
				if (l.getCities() == null) {
					l.setCities(new TreeSet<>(cityComparator));
				}
				l.addCity(lyon);
			});
			languages3.forEach(l -> {
				if (l.getCities() == null) {
					l.setCities(new TreeSet<>(cityComparator));
				}
				l.addCity(paris);
			});
			
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(paris);
		}
		
		@Test
		@UseCase(relation = @Relation(type = MANY_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = JOIN))
		void tablePerClassManyToMany_indexed_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEntityMappingBuilder<Language, Identifier<Long>> languageBuilder = entityBuilder(Language.class, LONG_TYPE)
					.mapKey(Language::getId, ALREADY_ASSIGNED)
					.map(Language::getCode);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityConfiguration = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					)
					.mapManyToMany(City::getSpokenLanguages, languageBuilder)
						.indexed()
						.initializeWith(KeepOrderSet::new)	// to be coherent with indexed nature of the relation
						.fetchSeparately()
					;
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityConfiguration.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			
			Language language1 = new Language(1L, "FR");
			Language language2 = new Language(2L, "EN");
			List<Language> languages1 = Arrays.asList(language1, language2);
			Collections.shuffle(languages1);
			grenoble.setSpokenLanguages(new KeepOrderSet<>(languages1));
			
			Language language3 = new Language(3L, "DE");
			List<Language> languages2 = Arrays.asList(language3);
			Collections.shuffle(languages2);
			lyon.setSpokenLanguages(new KeepOrderSet<>(languages2));
			
			Language language4 = new Language(4L, "ES");
			Language language5 = new Language(5L, "IT");
			Language language6 = new Language(6L, "PT");
			List<Language> languages3 = Arrays.asList(language4, language5, language6);;
			Collections.shuffle(languages3);
			paris.setSpokenLanguages(new KeepOrderSet<>(languages3));
			
			cityPersister.insert(grenoble, lyon, paris);
			
			Set<City> loadedCities = cityPersister.select(grenoble.getId(), lyon.getId(), paris.getId());
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(paris.getId());
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Language> languagePrinter = new ObjectPrinterBuilder<Language>()
					.addProperty(Language::getCode)
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getSpokenLanguages, Language.class)
					.withPrinter(AbstractIdentifier.class, chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Language.class, languagePrinter::toString)
					.build();
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(paris);
		}
	}
	
	@Nested
	class ManyToOne {
		
		@Test
		@UseCase(relation = @Relation(type = MANY_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_SOURCE, fetch = JOIN))
		void manyToTablePerClassOne() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<City> timestampedPersistentBeanMapping =
					embeddableBuilder(City.class)
							.map(City::getName)
							.embed(City::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Country, Identifier<Long>> countryConfiguration =
					entityBuilder(Country.class, LONG_TYPE)
							.mapKey(Country::getId, ALREADY_ASSIGNED)
							.map(Country::getName)
							.mapPolymorphism(PolymorphismPolicy.<Country>tablePerClass()
									.addSubClass(subentityBuilder(Realm.class), "REALM")
									.addSubClass(subentityBuilder(Republic.class), "REPUBLIC")
							);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityBuilder = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, ALREADY_ASSIGNED)
					.mapManyToOne(City::getCountry, countryConfiguration)
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Republic france = new Republic(42L);
			france.setName("France");
			City grenoble = new City(1);
			grenoble.setCountry(france);
			City lyon = new City(2);
			lyon.setCountry(france);
			Realm uk = new Realm(142L);
			uk.setName("United Kingdom");
			City london = new City(3);
			london.setCountry(uk);
			cityPersister.insert(grenoble, lyon, london);
			
			Set<City> loadedCities = cityPersister.select(Arrays.asList(grenoble.getId(), lyon.getId(), london.getId()));
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Country> vehiclePrinter = new ObjectPrinterBuilder<Country>()
					.addProperty(Country::getId)
					.addProperty(Country::getClass)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getTimestamp)
					.addProperty(City::getCountry)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Country.class, vehiclePrinter::toString)
					.build();
			
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(london.getId());
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(london);
		}
		
		@Test
		@UseCase(relation = @Relation(type = MANY_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_SOURCE, fetch = SEPARATE_QUERY))
		void manyToTablePerClassOne_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEmbeddableMappingBuilder<City> timestampedPersistentBeanMapping =
					embeddableBuilder(City.class)
							.map(City::getName)
							.embed(City::getTimestamp, embeddableBuilder(Timestamp.class)
									.map(Timestamp::getCreationDate)
									.map(Timestamp::getModificationDate));
			
			FluentEntityMappingBuilder<Country, Identifier<Long>> countryConfiguration =
					entityBuilder(Country.class, LONG_TYPE)
							.mapKey(Country::getId, ALREADY_ASSIGNED)
							.map(Country::getName)
							.mapPolymorphism(PolymorphismPolicy.<Country>tablePerClass()
									.addSubClass(subentityBuilder(Realm.class), "REALM")
									.addSubClass(subentityBuilder(Republic.class), "REPUBLIC")
							);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityBuilder = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, ALREADY_ASSIGNED)
					.mapManyToOne(City::getCountry, countryConfiguration)
						.fetchSeparately()
					.mapSuperClass(timestampedPersistentBeanMapping);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Republic france = new Republic(42L);
			france.setName("France");
			City grenoble = new City(1);
			grenoble.setCountry(france);
			City lyon = new City(2);
			lyon.setCountry(france);
			Realm uk = new Realm(142L);
			uk.setName("United Kingdom");
			City london = new City(3);
			london.setCountry(uk);
			cityPersister.insert(grenoble, lyon, london);
			
			Set<City> loadedCities = cityPersister.select(Arrays.asList(grenoble.getId(), lyon.getId(), london.getId()));
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Country> vehiclePrinter = new ObjectPrinterBuilder<Country>()
					.addProperty(Country::getId)
					.addProperty(Country::getClass)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getTimestamp)
					.addProperty(City::getCountry)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Country.class, vehiclePrinter::toString)
					.build();
			
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(london.getId());
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(london);
		}
		
		@Test
		@UseCase(relation = @Relation(type = MANY_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_SOURCE, fetch = JOIN))
		void tablePerClassManyToOne() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEntityMappingBuilder<Country, Identifier<Long>> countryConfiguration =
					entityBuilder(Country.class, LONG_TYPE)
							.mapKey(Country::getId, ALREADY_ASSIGNED)
							.map(Country::getName);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityBuilder = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					).mapManyToOne(City::getCountry, countryConfiguration);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			Town london = new Town(3L);
			london.setName("London");
			
			Country france = new Country(42L);
			france.setName("France");
			grenoble.setCountry(france);
			lyon.setCountry(france);
			Country uk = new Country(142L);
			uk.setName("United Kingdom");
			london.setCountry(uk);
			cityPersister.insert(grenoble, lyon, london);
			
			Set<City> loadedCities = cityPersister.select(Arrays.asList(grenoble.getId(), lyon.getId(), london.getId()));
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Country> countryPrinter = new ObjectPrinterBuilder<Country>()
					.addProperty(Country::getId)
					.addProperty(Country::getName)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getCountry)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Country.class, countryPrinter::toString)
					.build();
			
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(london.getId());
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(london);
		}
		
		@Test
		@UseCase(relation = @Relation(type = MANY_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_SOURCE, fetch = SEPARATE_QUERY))
		void tablePerClassManyToOne_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEntityMappingBuilder<Country, Identifier<Long>> countryConfiguration =
					entityBuilder(Country.class, LONG_TYPE)
							.mapKey(Country::getId, ALREADY_ASSIGNED)
							.map(Country::getName);
			
			FluentEntityMappingBuilder<City, Identifier<Long>> cityBuilder = entityBuilder(City.class, LONG_TYPE)
					.mapKey(City::getId, ALREADY_ASSIGNED)
					.map(City::getName)
					.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
							.addSubClass(subentityBuilder(Village.class)
									.map(Village::getBarCount), "V")
							.addSubClass(subentityBuilder(Town.class)
									.map(Town::getDiscotecCount), "T")
					).mapManyToOne(City::getCountry, countryConfiguration)
						.fetchSeparately();
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<City, Identifier<Long>> cityPersister = testInstance.resolve(cityBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			// insert
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Town lyon = new Town(17L);
			lyon.setDiscotecCount(123);
			lyon.setName("Lyon");
			Town paris = new Town(19L);
			paris.setName("Paris");
			Town london = new Town(3L);
			london.setName("London");
			
			Country france = new Country(42L);
			france.setName("France");
			grenoble.setCountry(france);
			lyon.setCountry(france);
			Country uk = new Country(142L);
			uk.setName("United Kingdom");
			london.setCountry(uk);
			cityPersister.insert(grenoble, lyon, london);
			
			Set<City> loadedCities = cityPersister.select(Arrays.asList(grenoble.getId(), lyon.getId(), london.getId()));
			
			// we use a printer to compare our results because entities override equals() which only keep "id" into account
			// which is far from sufficient for ou checking
			// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
			ObjectPrinter<Country> countryPrinter = new ObjectPrinterBuilder<Country>()
					.addProperty(Country::getId)
					.addProperty(Country::getName)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.build();
			ObjectPrinter<City> cityPrinter = new ObjectPrinterBuilder<City>()
					.addProperty(City::getId)
					.addProperty(City::getName)
					.addProperty(City::getCountry)
					.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
					.withPrinter(Country.class, countryPrinter::toString)
					.build();
			
			Map<Identifier<Long>, City> loadedCitiesPerId = Iterables.map(loadedCities, City::getId);
			City loadedCity1 = loadedCitiesPerId.get(grenoble.getId());
			City loadedCity2 = loadedCitiesPerId.get(lyon.getId());
			City loadedCity3 = loadedCitiesPerId.get(london.getId());
			
			assertThat(loadedCity1)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(grenoble);
			
			assertThat(loadedCity2)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(lyon);
			
			assertThat(loadedCity3)
					.usingComparator(Comparator.comparing(cityPrinter::toString))
					.withRepresentation(new PartialRepresentation<>(City.class, cityPrinter))
					.isEqualTo(london);
		}
	}
	
	@Nested
	class MapWithEntities {
		
		@Test
		void crud_valuesAreEntities() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.map(Person::getName)
					.mapMap(Person::getMapPropertyMadeOfEntityAsValue, String.class, Country.class)
					.withValueMapping(entityBuilder(Country.class, LONG_TYPE)
							.mapKey(Country::getId, ALREADY_ASSIGNED)
							.map(Country::getName)
							.mapPolymorphism(PolymorphismPolicy.<Country>tablePerClass()
									.addSubClass(subentityBuilder(Realm.class), "REALM")
									.addSubClass(subentityBuilder(Republic.class), "REPUBLIC")
							));
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			new DDLDeployer(persistenceContext).deployDDL();
			
			Person person = new Person(new PersistableIdentifier<>(1L));
			person.setMapPropertyMadeOfEntityAsValue(new LinkedHashMap<>());
			person.getMapPropertyMadeOfEntityAsValue().put("home", new Realm(1));
			person.getMapPropertyMadeOfEntityAsValue().put("office", new Republic(2));
			personPersister.insert(person);
			
			Person loaded = personPersister.select(person.getId());
			assertThat(loaded.getMapPropertyMadeOfEntityAsValue())
					.containsEntry("home", new Realm(1))
					.containsEntry("office", new Republic(2));
			
			loaded.getMapPropertyMadeOfEntityAsValue().remove("home");
			loaded.getMapPropertyMadeOfEntityAsValue().put("office", new Realm(3));
			loaded.getMapPropertyMadeOfEntityAsValue().put("secondary", new Republic(4));
			personPersister.update(loaded, person, true);
			
			Person reloaded = personPersister.select(person.getId());
			assertThat(reloaded.getMapPropertyMadeOfEntityAsValue())
					.containsOnlyKeys("office", "secondary")
					.containsEntry("office", new Realm(3))
					.containsEntry("secondary", new Republic(4));
			
			personPersister.delete(reloaded);
			
			Long mapRowCount = persistenceContext.newQuery("select count(*) as cnt from Person_mapPropertyMadeOfEntityAsValue", Long.class)
					.mapKey("cnt", Long.class)
					.execute(Accumulators.getFirst());
			assertThat(mapRowCount).isEqualTo(0L);
		}
		
		@Test
		void crud_valuesAreEntities_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.map(Person::getName)
					.mapMap(Person::getMapPropertyMadeOfEntityAsValue, String.class, Country.class)
					.withValueMapping(entityBuilder(Country.class, LONG_TYPE)
							.mapKey(Country::getId, ALREADY_ASSIGNED)
							.map(Country::getName)
							.mapPolymorphism(PolymorphismPolicy.<Country>tablePerClass()
									.addSubClass(subentityBuilder(Realm.class), "REALM")
									.addSubClass(subentityBuilder(Republic.class), "REPUBLIC")
							)
						).fetchSeparately();
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			new DDLDeployer(persistenceContext).deployDDL();
			
			Person person = new Person(new PersistableIdentifier<>(1L));
			person.setMapPropertyMadeOfEntityAsValue(new LinkedHashMap<>());
			person.getMapPropertyMadeOfEntityAsValue().put("home", new Realm(1));
			person.getMapPropertyMadeOfEntityAsValue().put("office", new Republic(2));
			personPersister.insert(person);
			
			Person loaded = personPersister.select(person.getId());
			assertThat(loaded.getMapPropertyMadeOfEntityAsValue())
					.containsEntry("home", new Realm(1))
					.containsEntry("office", new Republic(2));
			
			loaded.getMapPropertyMadeOfEntityAsValue().remove("home");
			loaded.getMapPropertyMadeOfEntityAsValue().put("office", new Realm(3));
			loaded.getMapPropertyMadeOfEntityAsValue().put("secondary", new Republic(4));
			personPersister.update(loaded, person, true);
			
			Person reloaded = personPersister.select(person.getId());
			assertThat(reloaded.getMapPropertyMadeOfEntityAsValue())
					.containsOnlyKeys("office", "secondary")
					.containsEntry("office", new Realm(3))
					.containsEntry("secondary", new Republic(4));
			
			personPersister.delete(reloaded);
			
			Long mapRowCount = persistenceContext.newQuery("select count(*) as cnt from Person_mapPropertyMadeOfEntityAsValue", Long.class)
					.mapKey("cnt", Long.class)
					.execute(Accumulators.getFirst());
			assertThat(mapRowCount).isEqualTo(0L);
		}
		
		@Test
		void crud_keysAreEntities() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.map(Person::getName)
					.mapMap(Person::getMapPropertyMadeOfEntityAsKey, Country.class, String.class)
					.withKeyMapping(entityBuilder(Country.class, LONG_TYPE)
							.mapKey(Country::getId, ALREADY_ASSIGNED)
							.map(Country::getName)
							.mapPolymorphism(PolymorphismPolicy.<Country>tablePerClass()
									.addSubClass(subentityBuilder(Realm.class), "REALM")
									.addSubClass(subentityBuilder(Republic.class), "REPUBLIC")
							));
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			new DDLDeployer(persistenceContext).deployDDL();
			
			Person person = new Person(new PersistableIdentifier<>(10L));
			person.setMapPropertyMadeOfEntityAsKey(new LinkedHashMap<>());
			person.getMapPropertyMadeOfEntityAsKey().put(new Realm(1), "Grenoble");
			person.getMapPropertyMadeOfEntityAsKey().put(new Republic(2), "Lyon");
			personPersister.insert(person);
			
			Person loaded = personPersister.select(person.getId());
			assertThat(loaded.getMapPropertyMadeOfEntityAsKey())
					.containsEntry(new Realm(1), "Grenoble")
					.containsEntry(new Republic(2), "Lyon");
			
			loaded.getMapPropertyMadeOfEntityAsKey().remove(new Realm(1));
			loaded.getMapPropertyMadeOfEntityAsKey().put(new Republic(2), "Paris");
			loaded.getMapPropertyMadeOfEntityAsKey().put(new Realm(3), "Marseille");
			personPersister.update(loaded, person, true);
			
			Person reloaded = personPersister.select(person.getId());
			assertThat(reloaded.getMapPropertyMadeOfEntityAsKey())
					.containsOnlyKeys(new Republic(2), new Realm(3))
					.containsEntry(new Republic(2), "Paris")
					.containsEntry(new Realm(3), "Marseille");
			
			personPersister.delete(reloaded);
			
			Long mapRowCount = persistenceContext.newQuery("select count(*) as cnt from Person_mapPropertyMadeOfEntityAsKey", Long.class)
					.mapKey("cnt", Long.class)
					.execute(Accumulators.getFirst());
			assertThat(mapRowCount).isEqualTo(0L);
		}
		
		@Test
		void crud_keysAreEntities_fetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
					.mapKey(Person::getId, ALREADY_ASSIGNED)
					.map(Person::getName)
					.mapMap(Person::getMapPropertyMadeOfEntityAsKey, Country.class, String.class)
					.withKeyMapping(entityBuilder(Country.class, LONG_TYPE)
							.mapKey(Country::getId, ALREADY_ASSIGNED)
							.map(Country::getName)
							.mapPolymorphism(PolymorphismPolicy.<Country>tablePerClass()
									.addSubClass(subentityBuilder(Realm.class), "REALM")
									.addSubClass(subentityBuilder(Republic.class), "REPUBLIC")
							)
						).fetchSeparately();
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			new DDLDeployer(persistenceContext).deployDDL();
			
			Person person = new Person(new PersistableIdentifier<>(10L));
			person.setMapPropertyMadeOfEntityAsKey(new LinkedHashMap<>());
			person.getMapPropertyMadeOfEntityAsKey().put(new Realm(1), "Grenoble");
			person.getMapPropertyMadeOfEntityAsKey().put(new Republic(2), "Lyon");
			personPersister.insert(person);
			
			Person loaded = personPersister.select(person.getId());
			assertThat(loaded.getMapPropertyMadeOfEntityAsKey())
					.containsEntry(new Realm(1), "Grenoble")
					.containsEntry(new Republic(2), "Lyon");
			
			loaded.getMapPropertyMadeOfEntityAsKey().remove(new Realm(1));
			loaded.getMapPropertyMadeOfEntityAsKey().put(new Republic(2), "Paris");
			loaded.getMapPropertyMadeOfEntityAsKey().put(new Realm(3), "Marseille");
			personPersister.update(loaded, person, true);
			
			Person reloaded = personPersister.select(person.getId());
			assertThat(reloaded.getMapPropertyMadeOfEntityAsKey())
					.containsOnlyKeys(new Republic(2), new Realm(3))
					.containsEntry(new Republic(2), "Paris")
					.containsEntry(new Realm(3), "Marseille");
			
			personPersister.delete(reloaded);
			
			Long mapRowCount = persistenceContext.newQuery("select count(*) as cnt from Person_mapPropertyMadeOfEntityAsKey", Long.class)
					.mapKey("cnt", Long.class)
					.execute(Accumulators.getFirst());
			assertThat(mapRowCount).isEqualTo(0L);
		}
		
		@Test
		void select_keyAndValueAreEntities() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, Identifier.LONG_TYPE)
					.mapKey(Person::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(Person::getName)
					.mapMap(Person::getMapPropertyMadeOfEntityAsKeyAndValue, City.class, Country.class)
					.withKeyMapping(entityBuilder(City.class, LONG_TYPE)
							.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
							.map(City::getName)
							.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
									.addSubClass(subentityBuilder(Village.class)
											.map(Village::getBarCount), "V")
									.addSubClass(subentityBuilder(Town.class)
											.map(Town::getDiscotecCount), "T")
							)
						)
					.withValueMapping(entityBuilder(Country.class, LONG_TYPE)
							.mapKey(Country::getId, ALREADY_ASSIGNED)
							.map(Country::getName)
							.mapPolymorphism(PolymorphismPolicy.<Country>tablePerClass()
									.addSubClass(subentityBuilder(Realm.class), "REALM")
									.addSubClass(subentityBuilder(Republic.class), "REPUBLIC")
							)
						);
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			Town lyon = new Town(17L);
			lyon.setName("Lyon");
			lyon.setDiscotecCount(123);
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Person person = new Person(new PersistableIdentifier<>(1L));
			person.setMapPropertyMadeOfEntityAsKeyAndValue(Maps.forHashMap(City.class, Country.class)
					.add(grenoble, new Realm(1))
					.add(lyon, new Realm(2))
			);
			
			personPersister.insert(person);
			
			Person loadedPerson = personPersister.select(person.getId());
			assertThat(loadedPerson.getMapPropertyMadeOfEntityAsKeyAndValue()).isEqualTo(Maps.forHashMap(City.class, Country.class)
					.add(grenoble, new Realm(1))
					.add(lyon, new Realm(2))
			);
		}
		
		@Test
		void select_keyAndValueAreEntities_bothFetchSeparately() {
			PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
			
			FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, Identifier.LONG_TYPE)
					.mapKey(Person::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
					.map(Person::getName)
					.mapMap(Person::getMapPropertyMadeOfEntityAsKeyAndValue, City.class, Country.class)
					.withKeyMapping(entityBuilder(City.class, LONG_TYPE)
							.mapKey(City::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
							.map(City::getName)
							.mapPolymorphism(PolymorphismPolicy.<City>tablePerClass()
									.addSubClass(subentityBuilder(Village.class)
											.map(Village::getBarCount), "V")
									.addSubClass(subentityBuilder(Town.class)
											.map(Town::getDiscotecCount), "T")
							)
					)
					.fetchSeparately()
					.withValueMapping(entityBuilder(Country.class, LONG_TYPE)
							.mapKey(Country::getId, ALREADY_ASSIGNED)
							.map(Country::getName)
							.mapPolymorphism(PolymorphismPolicy.<Country>tablePerClass()
									.addSubClass(subentityBuilder(Realm.class), "REALM")
									.addSubClass(subentityBuilder(Republic.class), "REPUBLIC")
							)
					)
					.fetchSeparately();
			
			AggregateResolver testInstance = new AggregateResolver(persistenceContext);
			EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
			
			DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
			ddlDeployer.deployDDL();
			
			Town lyon = new Town(17L);
			lyon.setName("Lyon");
			lyon.setDiscotecCount(123);
			Village grenoble = new Village(42L);
			grenoble.setName("Grenoble");
			grenoble.setBarCount(51);
			Person person = new Person(new PersistableIdentifier<>(1L));
			person.setMapPropertyMadeOfEntityAsKeyAndValue(Maps.forHashMap(City.class, Country.class)
					.add(grenoble, new Realm(1))
					.add(lyon, new Realm(2))
			);
			
			personPersister.insert(person);
			
			Person loadedPerson = personPersister.select(person.getId());
			assertThat(loadedPerson.getMapPropertyMadeOfEntityAsKeyAndValue()).isEqualTo(Maps.forHashMap(City.class, Country.class)
					.add(grenoble, new Realm(1))
					.add(lyon, new Realm(2))
			);
		}
	}
}
