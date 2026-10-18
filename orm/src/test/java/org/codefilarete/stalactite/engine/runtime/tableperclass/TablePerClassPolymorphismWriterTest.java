package org.codefilarete.stalactite.engine.runtime.tableperclass;

import java.sql.SQLException;
import java.util.Comparator;
import java.util.TreeSet;
import javax.sql.DataSource;

import org.assertj.core.api.recursive.comparison.RecursiveComparisonConfiguration;
import org.codefilarete.stalactite.dsl.FluentMappings;
import org.codefilarete.stalactite.dsl.PolymorphismPolicy;
import org.codefilarete.stalactite.dsl.embeddable.FluentEmbeddableMappingBuilder;
import org.codefilarete.stalactite.dsl.entity.FluentEntityMappingBuilder;
import org.codefilarete.stalactite.engine.EntityPersister;
import org.codefilarete.stalactite.engine.PartialRepresentation;
import org.codefilarete.stalactite.engine.PersistenceContext;
import org.codefilarete.stalactite.engine.configurer.resolver.AggregateResolver;
import org.codefilarete.stalactite.engine.model.AbstractVehicle;
import org.codefilarete.stalactite.engine.model.Car;
import org.codefilarete.stalactite.engine.model.Color;
import org.codefilarete.stalactite.engine.model.Person;
import org.codefilarete.stalactite.engine.model.Timestamp;
import org.codefilarete.stalactite.engine.model.Truck;
import org.codefilarete.stalactite.engine.model.Vehicle;
import org.codefilarete.stalactite.engine.runtime.test.UseCase;
import org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation;
import org.codefilarete.stalactite.id.AbstractIdentifier;
import org.codefilarete.stalactite.id.Identifier;
import org.codefilarete.stalactite.id.PersistedIdentifier;
import org.codefilarete.stalactite.id.StatefulIdentifierAlreadyAssignedIdentifierPolicy;
import org.codefilarete.stalactite.sql.ConnectionProvider;
import org.codefilarete.stalactite.sql.Dialect;
import org.codefilarete.stalactite.sql.ddl.DDLDeployer;
import org.codefilarete.stalactite.sql.hsqldb.HSQLDBDialectBuilder;
import org.codefilarete.stalactite.sql.hsqldb.test.HSQLDBInMemoryDataSource;
import org.codefilarete.stalactite.sql.statement.binder.LambdaParameterBinder;
import org.codefilarete.stalactite.sql.statement.binder.NullAwareParameterBinder;
import org.codefilarete.tool.collection.Arrays;
import org.codefilarete.tool.function.Functions;
import org.codefilarete.trace.ObjectPrinterBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.codefilarete.stalactite.dsl.FluentMappings.embeddableBuilder;
import static org.codefilarete.stalactite.dsl.FluentMappings.entityBuilder;
import static org.codefilarete.stalactite.dsl.FluentMappings.subentityBuilder;
import static org.codefilarete.stalactite.dsl.property.CascadeOptions.RelationMode.ALL_ORPHAN_REMOVAL;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Polymorphism.TABLE_PER_CLASS;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.Fetch.JOIN;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.RelationOwnership.BY_ASSOCIATION_TABLE;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.RelationOwnership.BY_SOURCE;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.RelationOwnership.BY_TARGET;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.Type.ONE_TO_MANY;
import static org.codefilarete.stalactite.engine.runtime.test.UseCase.Relation.Type.ONE_TO_ONE;
import static org.codefilarete.stalactite.id.Identifier.LONG_TYPE;
import static org.codefilarete.stalactite.id.Identifier.identifierBinder;
import static org.codefilarete.stalactite.id.StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED;
import static org.codefilarete.stalactite.sql.statement.binder.DefaultParameterBinders.INTEGER_PRIMITIVE_BINDER;
import static org.codefilarete.stalactite.sql.statement.binder.DefaultParameterBinders.LONG_PRIMITIVE_BINDER;

class TablePerClassPolymorphismWriterTest {
	
	private static final RecursiveComparisonConfiguration RECURSIVE_COMPARISON_CONFIGURATION = RecursiveComparisonConfiguration.builder()
			.withComparatorForType((id1, id2) -> (int) ((long) id2.getDelegate() - (long) id1.getDelegate()), AbstractIdentifier.class)
			.build();
	private static final Dialect DIALECT = HSQLDBDialectBuilder.defaultHSQLDBDialect();
	private final DataSource dataSource = new HSQLDBInMemoryDataSource();
//	private final ConnectionProvider connectionProvider = new CurrentThreadConnectionProvider(dataSource);
//	private PersistenceContext persistenceContext;
	
	@BeforeAll
	static void initBinders() {
		// binder creation for our identifier
		DIALECT.getColumnBinderRegistry().register((Class) Identifier.class, identifierBinder(LONG_PRIMITIVE_BINDER));
		DIALECT.getSqlTypeRegistry().put(Identifier.class, "int");
		DIALECT.getColumnBinderRegistry().register(Color.class, new NullAwareParameterBinder<>(new LambdaParameterBinder<>(INTEGER_PRIMITIVE_BINDER, Color::new, Color::getRgb)));
		DIALECT.getSqlTypeRegistry().put(Color.class, "int");
	}
	
	@Test
	@UseCase(polymorphism = TABLE_PER_CLASS)
	void crud() throws SQLException {
		PersistenceContext persistenceContext = new PersistenceContext(dataSource, DIALECT);
		ConnectionProvider connectionProvider = persistenceContext.getConnectionProvider();
		
		FluentEntityMappingBuilder<AbstractVehicle, Identifier<Long>> personBuilder = entityBuilder(AbstractVehicle.class, Identifier.LONG_TYPE)
				.mapKey(AbstractVehicle::getId, StatefulIdentifierAlreadyAssignedIdentifierPolicy.ALREADY_ASSIGNED)
				.mapPolymorphism(PolymorphismPolicy.<AbstractVehicle>tablePerClass()
						.addSubClass(FluentMappings.subentityBuilder(Car.class)
								.map(Car::getId)
								.map(Car::getModel))
						.addSubClass(FluentMappings.subentityBuilder(Truck.class)
								.map(Truck::getId)
								.map(Truck::getColor)));
		
		AggregateResolver testInstance = new AggregateResolver(persistenceContext);
		EntityPersister<AbstractVehicle, Identifier<Long>> persister = testInstance.resolve(personBuilder.getConfiguration());
		
		new DDLDeployer(persistenceContext).deployDDL();
		
		Car dummyCar = new Car(1L);
		dummyCar.setModel("Renault");
		Truck dummyTruck = new Truck(2L);
		dummyTruck.setColor(new Color(42));
		
		// insert test
		persister.insert(Arrays.asList(dummyCar, dummyTruck));
		
		Car dummyCarModified = new Car(1L);
		dummyCarModified.setModel("Peugeot");
		Truck dummyTruckModified = new Truck(2L);
		dummyTruckModified.setColor(new Color(99));
		
		persister.update(dummyCarModified, dummyCar, true);
		
		persister.update(dummyTruckModified, dummyTruck, true);
		
		connectionProvider.giveConnection().commit();
		persister.delete(dummyCarModified);
		persister.delete(dummyTruckModified);
		connectionProvider.giveConnection().rollback();
		
		persister.delete(Arrays.asList(dummyCarModified, dummyTruckModified));
		
		connectionProvider.giveConnection().rollback();
		
		assertThat(persister.select(dummyTruck.getId()))
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(dummyTruckModified);
		assertThat(persister.select(dummyCar.getId()))
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(dummyCarModified);
		assertThat(persister.select(Arrays.asSet(dummyCar.getId(), dummyTruck.getId())))
				.usingRecursiveFieldByFieldElementComparator(RECURSIVE_COMPARISON_CONFIGURATION)
				.containsExactlyInAnyOrder(dummyCarModified, dummyTruckModified);
	}
	
	@Test
	@UseCase(relation = @Relation(type = ONE_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_SOURCE, fetch = JOIN))
	void oneToTablePerClassOne_crud() {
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
		AggregateResolver testInstance = new AggregateResolver(persistenceContext);
		EntityPersister<Vehicle, Identifier<Long>> vehiclePersister = testInstance.resolve(vehicleConfiguration.getConfiguration());
		
		FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
				.mapKey(Person::getId, ALREADY_ASSIGNED)
				.mapOneToOne(Person::getVehicle, vehicleConfiguration).cascading(ALL_ORPHAN_REMOVAL)
				.mapSuperClass(timestampedPersistentBeanMapping);
		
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
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		
		// updating embedded value
		person.setTimestamp(new Timestamp());
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		
		
		// we use a printer to compare our results because entities override equals() which only keep "id" into account
		// which is far from sufficient for ou checking
		// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
		ObjectPrinterBuilder.ObjectPrinter<Vehicle> vehiclePrinter = new ObjectPrinterBuilder<Vehicle>()
				.addProperty(Vehicle::getId)
				.addProperty(Vehicle::getClass)
				.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
				.build();
		ObjectPrinterBuilder.ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
				.addProperty(Person::getId)
				.addProperty(Person::getName)
				.addProperty(Person::getTimestamp)
				.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
				.withPrinter(Vehicle.class, vehiclePrinter::toString)
				.build();
		
		assertThat(loadedPerson)
				.usingComparator(Comparator.comparing(personPrinter::toString))
				.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
				.isEqualTo(person);
		
		// updating one-to-one relation
		person.setVehicle(new Truck(666L));
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		// checking for orphan removal (relation was marked as such)
		assertThat(vehiclePersister.select(new PersistedIdentifier<>(42L))).isNull();
		
		// nullifying one-to-one relation
		person.setVehicle(null);
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		// checking for orphan removal (relation was marked as such)
		assertThat(vehiclePersister.select(new PersistedIdentifier<>(666L))).isNull();
		
		
		// setting new one-to-one relation
		person.setVehicle(new Truck(17L));
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		
		// testing deletion
		personPersister.delete(person);
		assertThat(personPersister.select(person.getId())).isNull();
		// checking for orphan removal (relation was marked as such)
		assertThat(vehiclePersister.select(new PersistedIdentifier<>(17L))).isNull();
	}
	
	@Test
	@UseCase(relation = @Relation(type = ONE_TO_ONE, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = JOIN))
	void oneToTablePerClassOne_ownedByTarget_crud() {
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
				.mapOneToOne(Person::getVehicle, vehicleConfiguration).cascading(ALL_ORPHAN_REMOVAL)
					.mappedBy(Vehicle::getOwner)
				.mapSuperClass(timestampedPersistentBeanMapping);
		
		AggregateResolver testInstance = new AggregateResolver(persistenceContext);
		EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
		
		DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
		ddlDeployer.deployDDL();
		
		// we create the vehicle persister AFTER schema generation because its tables may conflict with the one generated by
		// the person persister on the ownerId from time to time : this is random due to DDLDeployer that is agnostic about
		// the persisters order in the persister registry
		EntityPersister<Vehicle, Identifier<Long>> vehiclePersister = testInstance.resolve(vehicleConfiguration.getConfiguration());
		
		// insert
		Person person = new Person(1);
		Car car = new Car(42L);
		car.setColor(new Color(17));
		person.setVehicle(car);
		car.setOwner(person);
		personPersister.insert(person);
		Person loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		
		// updating embedded value
		person.setTimestamp(new Timestamp());
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		
		
		// we use a printer to compare our results because entities override equals() which only keep "id" into account
		// which is far from sufficient for ou checking
		// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
		ObjectPrinterBuilder.ObjectPrinter<Vehicle> vehiclePrinter = new ObjectPrinterBuilder<Vehicle>()
				.addProperty(Vehicle::getId)
				.addProperty(Vehicle::getClass)
				.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
				.build();
		ObjectPrinterBuilder.ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
				.addProperty(Person::getId)
				.addProperty(Person::getName)
				.addProperty(Person::getTimestamp)
				.withPrinter(AbstractIdentifier.class, Functions.chain(AbstractIdentifier::getDelegate, String::valueOf))
				.withPrinter(Vehicle.class, vehiclePrinter::toString)
				.build();
		
		assertThat(loadedPerson)
				.usingComparator(Comparator.comparing(personPrinter::toString))
				.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
				.isEqualTo(person);
		// ensuring that reverse side is also set
		assertThat(loadedPerson.getVehicle().getOwner()).isEqualTo(loadedPerson);
		
		// updating one-to-one relation
		Truck truck666 = new Truck(666L);
		person.setVehicle(truck666);
		truck666.setOwner(person);
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		// checking for orphan removal (relation was marked as such)
		assertThat(vehiclePersister.select(new PersistedIdentifier<>(42L))).isNull();
		
		// nullifying one-to-one relation
		person.setVehicle(null);
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		// checking for orphan removal (relation was marked as such)
		assertThat(vehiclePersister.select(new PersistedIdentifier<>(666L))).isNull();
		
		
		// setting new one-to-one relation
		Truck truck17 = new Truck(17L);
		person.setVehicle(truck17);
		truck17.setOwner(person);
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		
		// testing deletion
		personPersister.delete(person);
		assertThat(personPersister.select(person.getId())).isNull();
		// checking for orphan removal (relation was marked as such)
		assertThat(vehiclePersister.select(new PersistedIdentifier<>(17L))).isNull();
	}
	
	@Test
	@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_ASSOCIATION_TABLE, fetch = JOIN))
	void oneToTablePerClassMany_crud() {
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
		AggregateResolver testInstance = new AggregateResolver(persistenceContext);
		EntityPersister<Vehicle, Identifier<Long>> vehiclePersister = testInstance.resolve(vehicleConfiguration.getConfiguration());
		
		Comparator<AbstractVehicle> vehicleComparator = Comparator.comparing(v -> v.getId().getDelegate());
		FluentEntityMappingBuilder<Person, Identifier<Long>> personBuilder = entityBuilder(Person.class, LONG_TYPE)
				.mapKey(Person::getId, ALREADY_ASSIGNED)
				.mapOneToMany(Person::getVehicles, vehicleConfiguration)
					.cascading(ALL_ORPHAN_REMOVAL)
					.initializeWith(() -> new TreeSet<>(vehicleComparator))	// only for test stability
				.mapSuperClass(timestampedPersistentBeanMapping);
		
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
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		
		// updating embedded value
		person.setTimestamp(new Timestamp());
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		
		
		// we use a printer to compare our results because entities override equals() which only keep "id" into account
		// which is far from sufficient for ou checking
		// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
		ObjectPrinterBuilder.ObjectPrinter<AbstractVehicle> vehiclePrinter = new ObjectPrinterBuilder<AbstractVehicle>()
				.addProperty(AbstractVehicle::getId)
				.addProperty(Vehicle::getColor)
				.withPrinter(Identifier.class, Functions.chain(Identifier::getDelegate, String::valueOf))
				.build();
		ObjectPrinterBuilder.ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
				.addProperty(Person::getName)
				.addProperty(Person::getTimestamp)
				.addProperty(Person::getVehicles, AbstractVehicle.class)
				.withPrinter(Vehicle.class, vehiclePrinter::toString)
				.build();
		
		assertThat(loadedPerson)
				.usingComparator(Comparator.comparing(personPrinter::toString))
				.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
				.isEqualTo(person);
		
		// updating one-to-one relation
		person.getVehicles().removeIf(car::equals);
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		// checking for orphan removal (relation was marked as such)
		assertThat(vehiclePersister.select(car.getId())).isNull();
		
		// nullifying one-to-many relation
		person.setVehicles(null);
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		// checking for orphan removal (relation was marked as such)
		assertThat(vehiclePersister.select(truck.getId())).isNull();
		
		// setting new one-to-one relation
		Truck lonelyTruck = new Truck(666L);
		person.setVehicles(Arrays.asTreeSet(vehicleComparator, lonelyTruck));
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		
		// testing deletion
		personPersister.delete(person);
		assertThat(personPersister.select(person.getId())).isNull();
		// checking for orphan removal (relation was marked as such)
		assertThat(vehiclePersister.select(lonelyTruck.getId())).isNull();
	}
	
	@Test
	@UseCase(relation = @Relation(type = ONE_TO_MANY, polymorphism = TABLE_PER_CLASS, ownership = BY_TARGET, fetch = JOIN))
	void oneToTablePerClassMany_ownedByTarget_crud() {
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
					.cascading(ALL_ORPHAN_REMOVAL)
					.mappedBy(AbstractVehicle::getOwner)
					.initializeWith(() -> new TreeSet<>(vehicleComparator))	// only for test stability
				.mapSuperClass(timestampedPersistentBeanMapping);
		
		AggregateResolver testInstance = new AggregateResolver(persistenceContext);
		EntityPersister<Person, Identifier<Long>> personPersister = testInstance.resolve(personBuilder.getConfiguration());
		
		DDLDeployer ddlDeployer = new DDLDeployer(persistenceContext);
		ddlDeployer.deployDDL();
		
		// we create the vehicle persister AFTER schema generation because its tables may conflict with the one generated by
		// the person persister on the ownerId from time to time : this is random due to DDLDeployer that is agnostic about
		// the persisters order in the persister registry
		EntityPersister<Vehicle, Identifier<Long>> vehiclePersister = testInstance.resolve(vehicleConfiguration.getConfiguration());
		
		// insert
		Person person = new Person(1);
		Car car = new Car(42L);
		car.setColor(new Color(42));
		Truck truck = new Truck(17L);
		person.takeVehicles(Arrays.asTreeSet(vehicleComparator, car, truck));
		
		personPersister.insert(person);
		Person loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		
		// updating embedded value
		person.setTimestamp(new Timestamp());
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		
		
		// we use a printer to compare our results because entities override equals() which only keep "id" into account
		// which is far from sufficient for ou checking
		// Note that we don't use ObjectPrinterBuilder#printerFor because it takes getCities() into account whereas its code is not ready for recursion 
		ObjectPrinterBuilder.ObjectPrinter<AbstractVehicle> vehiclePrinter = new ObjectPrinterBuilder<AbstractVehicle>()
				.addProperty(AbstractVehicle::getId)
				.addProperty(Vehicle::getColor)
				.withPrinter(Identifier.class, Functions.chain(Identifier::getDelegate, String::valueOf))
				.build();
		ObjectPrinterBuilder.ObjectPrinter<Person> personPrinter = new ObjectPrinterBuilder<Person>()
				.addProperty(Person::getName)
				.addProperty(Person::getTimestamp)
				.addProperty(Person::getVehicles, AbstractVehicle.class)
				.withPrinter(Vehicle.class, vehiclePrinter::toString)
				.build();
		
		assertThat(loadedPerson)
				.usingComparator(Comparator.comparing(personPrinter::toString))
				.withRepresentation(new PartialRepresentation<>(Person.class, personPrinter))
				.isEqualTo(person);
		
		// updating one-to-one relation
		person.getVehicles().removeIf(car::equals);
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		// checking for orphan removal (relation was marked as such)
		assertThat(vehiclePersister.select(car.getId())).isNull();
		
		// nullifying one-to-many relation
		person.setVehicles(null);
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		// checking for orphan removal (relation was marked as such)
		assertThat(vehiclePersister.select(truck.getId())).isNull();
		
		// setting new one-to-one relation
		Truck lonelyTruck = new Truck(666L);
		person.takeVehicles(Arrays.asTreeSet(vehicleComparator, lonelyTruck));
		personPersister.update(person, loadedPerson, true);
		
		loadedPerson = personPersister.select(person.getId());
		assertThat(loadedPerson)
				.usingRecursiveComparison(RECURSIVE_COMPARISON_CONFIGURATION)
				.isEqualTo(person);
		
		// testing deletion
		personPersister.delete(person);
		assertThat(personPersister.select(person.getId())).isNull();
		// checking for orphan removal (relation was marked as such)
		assertThat(vehiclePersister.select(lonelyTruck.getId())).isNull();
	}
}
