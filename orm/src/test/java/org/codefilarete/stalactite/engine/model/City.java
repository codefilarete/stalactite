package org.codefilarete.stalactite.engine.model;

import java.util.Set;

import org.apache.commons.lang3.builder.ToStringBuilder;
import org.apache.commons.lang3.builder.ToStringStyle;
import org.codefilarete.stalactite.id.Identified;
import org.codefilarete.stalactite.id.Identifier;
import org.codefilarete.stalactite.id.PersistableIdentifier;

/**
 * @author Guillaume Mary
 */
public class City implements Identified<Long> {
	
	private Identifier<Long> id;
	
	private Timestamp timestamp;
	
	private String name;
	
	private Country country;
	
	private Set<Person> inhabitants;
	
	private State state;
	
	private Set<Street> streets;
	
	private Set<Language> spokenLanguages;
	
	public City() {
	}
	
	public City(long id) {
		this(new PersistableIdentifier<>(id));
	}
	
	public City(Identifier<Long> id) {
		this.id = id;
	}
	
	public City(long id, String name) {
		this(id);
		setName(name);
	}
	
	@Override
	public Identifier<Long> getId() {
		return id;
	}
	
	public Timestamp getTimestamp() {
		return timestamp;
	}
	
	public void setTimestamp(Timestamp timestamp) {
		this.timestamp = timestamp;
	}
	
	/**
	 * Implementation based on id, for any {@link java.util.Collection#contains(Object)} or {@link java.util.Collection#remove(Object)}
	 * 
	 * @param o the comparison object
	 * @return true if this equals the argument
	 */
	@Override
	public boolean equals(Object o) {
		if (this == o) return true;
		if (o == null || !this.getClass().isAssignableFrom(o.getClass())) {
			return false;
		}
		
		City city = (City) o;
		
		return id.getDelegate().equals(city.id.getDelegate());
	}
	
	/**
	 * Implementation based on id, for everything that needs a hash
	 * 
	 * @return id hashcode
	 */
	@Override
	public int hashCode() {
		return id.getDelegate().hashCode();
	}
	
	public String getName() {
		return name;
	}
	
	public void setName(String name) {
		this.name = name;
	}
	
	public Country getCountry() {
		return country;
	}
	
	public AbstractCountry getAbstractCountry() {
		return country;
	}
	
	public void setCountry(Country country) {
		this.country = country;
	}
	
	public Set<Person> getInhabitants() {
		return inhabitants;
	}
	
	public void setInhabitants(Set<Person> inhabitants) {
		this.inhabitants = inhabitants;
	}
	
	public State getState() {
		return state;
	}
	
	public void setState(State state) {
		this.state = state;
	}
	
	public Set<Street> getStreets() {
		return streets;
	}
	
	public void setStreets(Set<Street> streets) {
		this.streets = streets;
	}
	
	/**
	 * As a difference with {@link #setStreets(Set)}, this method also sets the city of each street to this city.
	 * @param streets the streets to add to this city
	 */
	public void addStreets(Set<Street> streets) {
		this.streets = streets;
		streets.forEach(street -> street.setCity(this));
	}
	
	public Set<Language> getSpokenLanguages() {
		return spokenLanguages;
	}
	
	public void setSpokenLanguages(Set<Language> spokenLanguages) {
		this.spokenLanguages = spokenLanguages;
	}
	
	/**
	 * Implemented for easier debug
	 *
	 * @return a simple representation of this
	 */
	@Override
	public String toString() {
		return ToStringBuilder.reflectionToString(this, ToStringStyle.SHORT_PREFIX_STYLE);
	}
}
