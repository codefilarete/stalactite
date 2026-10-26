package org.codefilarete.stalactite.engine.model;

import org.codefilarete.stalactite.id.Identified;
import org.codefilarete.stalactite.id.Identifier;
import org.codefilarete.stalactite.id.PersistableIdentifier;

public class Street implements Identified<Long> {
	
	private Identifier<Long> id;
	
	private String name;
	
	private City city;
	
	public Street() {
	}
	
	public Street(Identifier<Long> id) {
		this.id = id;
	}
	
	public Street(long id) {
		this(new PersistableIdentifier<>(id));
	}
	
	@Override
	public Identifier<Long> getId() {
		return id;
	}
	
	public void setId(Identifier<Long> id) {
		this.id = id;
	}
	
	public String getName() {
		return name;
	}
	
	public void setName(String name) {
		this.name = name;
	}
	
	public City getCity() {
		return city;
	}
	
	public void setCity(City city) {
		this.city = city;
	}
}
