package org.codefilarete.stalactite.engine.model;

import java.util.Set;

import org.codefilarete.stalactite.id.Identified;
import org.codefilarete.stalactite.id.Identifier;
import org.codefilarete.stalactite.id.PersistableIdentifier;

public class Language implements Identified<Long> {
	
	public static Language fromCode(Identifier<Long> id, String code) {
		return new Language(id, code);
	}
	
	private Identifier<Long> id;
	
	private String code;
	
	private Set<City> cities;
	
	public Language() {
	}
	
	public Language(long id, String code) {
		this(new PersistableIdentifier<>(id), code);
	}
	
	public Language(Identifier<Long> id, String code) {
		this.id = id;
		this.code = code;
	}
	
	@Override
	public Identifier<Long> getId() {
		return id;
	}
	
	public String getCode() {
		return code;
	}
	
	public Set<City> getCities() {
		return cities;
	}
	
	public void setCities(Set<City> cities) {
		this.cities = cities;
	}
	
	public void addCity(City city) {
		this.cities.add(city);
	}
}
