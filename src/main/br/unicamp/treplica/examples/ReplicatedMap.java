/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package br.unicamp.treplica.examples;

import java.io.Serializable;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import br.unicamp.treplica.Action;
import br.unicamp.treplica.StateMachine;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;

/**
 * This class... <p>
 *
 * @author Gustavo Maciel Dias Vieira
 * 
 * @param <K> the type of keys maintained by this map
 * @param <V> the type of mapped values
 */
public class ReplicatedMap<K, V> implements Map<K, V> {
    
    private StateMachine stateMachine;
    
    public ReplicatedMap(int nProcesses, String stableMedia) 
            throws TreplicaIOException, TreplicaSerializationException {
        this(new HashMap<K, V>(), nProcesses, stableMedia);
    }

    public ReplicatedMap(Map<K, V> map, int nProcesses, String stableMedia) 
            throws TreplicaIOException, TreplicaSerializationException {
        stateMachine = StateMachine.createPaxosSM((Serializable) map, 500, 
                nProcesses, true, stableMedia);
    }

    private Map<K, V> getMap() {
        @SuppressWarnings("unchecked")
        HashMap<K, V> map = (HashMap<K, V>) stateMachine.getState();
        return map;
    }
    
    private Map<K, V> getUnmodifiableMap() {
        return Collections.unmodifiableMap(getMap());
    }
    
    /* (non-Javadoc)
     * @see java.util.Map#clear()
     */
    public void clear() {
        try {
            stateMachine.execute(new ClearAction<K, V>());
        } catch (TreplicaException e) {
            throw new RuntimeException(e);
        }
    }

    /* (non-Javadoc)
     * @see Map#containsKey(Object)
     */
    public boolean containsKey(Object key) {
        return getMap().containsKey(key);
    }

    /* (non-Javadoc)
     * @see java.util.Map#containsValue(java.lang.Object)
     */
    public boolean containsValue(Object value) {
        return getMap().containsValue(value);
    }

    /* (non-Javadoc)
     * @see java.util.Map#entrySet()
     */
    public Set<Entry<K, V>> entrySet() {
        return getUnmodifiableMap().entrySet();
    }

    /* (non-Javadoc)
     * @see java.util.Map#get(java.lang.Object)
     */
    public V get(Object key) {
        return getMap().get(key);
    }

    /* (non-Javadoc)
     * @see java.util.Map#isEmpty()
     */
    public boolean isEmpty() {
        return getMap().isEmpty();
    }

    /* (non-Javadoc)
     * @see java.util.Map#keySet()
     */
    public Set<K> keySet() {
        return getUnmodifiableMap().keySet();
    }

    /* (non-Javadoc)
     * @see java.util.Map#put(java.lang.Object, java.lang.Object)
     */
    public V put(K key, V value) {
        try {
            stateMachine.execute(new PutAction<K, V>(key, value));
        } catch (TreplicaException e) {
            throw new RuntimeException(e);
        }
        return null;
    }

    /* (non-Javadoc)
     * @see java.util.Map#putAll(java.util.Map)
     */
    public void putAll(Map<? extends K, ? extends V> m) {
        try {
            stateMachine.execute(new PutAllAction<K, V>(m));
        } catch (TreplicaException e) {
            throw new RuntimeException(e);
        }
    }

    /* (non-Javadoc)
     * @see java.util.Map#remove(java.lang.Object)
     */
    public V remove(Object key) {
        try {
            stateMachine.execute(new RemoveAction<K, V>(key));
        } catch (TreplicaException e) {
            throw new RuntimeException(e);
        }
        return null;
    }

    /* (non-Javadoc)
     * @see java.util.Map#size()
     */
    public int size() {
        return getMap().size();
    }

    /* (non-Javadoc)
     * @see java.util.Map#values()
     */
    public Collection<V> values() {
        return getUnmodifiableMap().values();
    }

    protected static abstract class MapAction<K, V> implements Action {

        @SuppressWarnings("unchecked")
        public void executeOn(Object stateMachine) {
            executeOnMap((Map<K, V>) stateMachine);
        }
        
        public abstract void executeOnMap(Map<K, V> map);
        
    }
    
    protected static class ClearAction<K, V> extends MapAction<K, V> {
        
        @Override
        public void executeOnMap(Map<K, V> map) {
            map.clear();
        }
        
    }
    
    protected static class PutAction<K, V> extends MapAction<K, V> {
        
        private K key;
        private V value;
        
        public PutAction(K key, V value) {
            this.key = key;
            this.value = value;
        }
        
        @Override
        public void executeOnMap(Map<K, V> map) {
            map.put(key, value);
        }
        
    }

    protected static class PutAllAction<K, V> extends MapAction<K, V> {
        
        private Map<? extends K, ? extends V> m;
        
        public PutAllAction(Map<? extends K, ? extends V> m) {
            this.m = m;
        }
        
        @Override
        public void executeOnMap(Map<K, V> map) {
            map.putAll(m);
        }
        
    }

    protected static class RemoveAction<K, V> extends MapAction<K, V> {
        
        private Object key;
        
        public RemoveAction(Object key) {
            this.key = key;
        }
        
        @Override
        public void executeOnMap(Map<K, V> map) {
            map.remove(key);
        }
        
    }

}
