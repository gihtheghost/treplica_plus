/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Luiz Eduardo Buzato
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

package br.unicamp.treplica.common;

import java.io.Serializable;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.NoSuchElementException;

/**
 * @author Luiz Eduardo Buzato
 *
 */

public class ChangeLogHistory {
	
		CheckpointStore checkpoints = new CheckpointStore(); 
	    
	    HashMap<Long, ChangesStore> changesStore = new HashMap<Long, ChangesStore>();
	    
        ChangeLogHistory() {
        	checkpoints.clear();
        	changesStore.clear();
        }
        
        public void clear() {
        	checkpoints.clear();
        	changesStore.clear();	
        }
        
        public boolean isEmpty() {
        	return (checkpoints.isEmpty() && changesStore.isEmpty());
        }
        
        /*
         * Methods dealing with checkpoints
         * 
         * 
         */
        
        /**
         * 
         * readCheckpoint
         * 
         * @param checkpointId
         * 
         * @return checkpoint (Serializable); null if a checkpoint identified
         * by checkpointId has not been found in the checkpoint store.
         * 
         */
        public Serializable readCheckpoint(long checkpointId) {
        	Serializable aCheckpoint = null;
        	
        	aCheckpoint = checkpoints.readCheckpoint(checkpointId);
        	
        	return aCheckpoint;
        }
        
        public void writeCheckpoint(long checkpointId, Serializable checkpoint) {
        	
        	checkpoints.writeCheckpoint(checkpointId, checkpoint);
        	
        }
        
        public Serializable deleteCheckpoint(long checkpointId) throws NoSuchElementException {
        	return checkpoints.deleteCheckpoint(checkpointId);
        }
        
        /**
         * readMostRecentCheckpoint
         * 
         * @return checkpoint most recently stored into the checkpoint store;
         * null if the checkpoint store is empty.
         * checkpoint must honor Serializable.
         * 
         */
        public Serializable readMostRecentCheckpoint() {
        	return checkpoints.readMostRecentCheckpoint();
        }
        
        public long numberOfCheckpoints() {
        	return checkpoints.numberOfCheckpoints();
        }
        
        public long mostRecentCheckpoint() {
        	return checkpoints.mostRecentCheckpoint();
        }
        
        /*
         * Methods dealing with change blocks and changes associated
         * with a checkpoint
         */
        
        public void writeChange(long checkpointId, long changeBlockId, Serializable change) {
        	ChangesStore targetChangesStore = null;
        	
        	if (changesStore.containsKey(checkpointId)) {
        		targetChangesStore = changesStore.get(checkpointId);        		
        	} else {
        		targetChangesStore = new ChangesStore();
        		changesStore.put(checkpointId, targetChangesStore);
        	}
        	
    		targetChangesStore.writeChange(changeBlockId, change);
        }
        
        public LinkedList<Serializable> readChanges(long checkpointId, long changeBlockId) {
        	LinkedList<Serializable> theChanges = null;
        	ChangesStore targetChangesStore = null;
        	
        	if (changesStore.containsKey(checkpointId)) {
        		targetChangesStore = changesStore.get(checkpointId);
        		theChanges = targetChangesStore.readChanges(changeBlockId);
        	}
        	
        	return theChanges;
        }
        
        /*
         * FIXME: deletion of ChangesStore elements is poorly defined
         *        must redesign this part of the ChangeLogHistory
         *        and consequently the API of ChangesStore
         *        For while, this is not a major concern because
         *        for every checkpoint that is collected from the
         *        ChangeLogHistory I will simply clear the corresponding
         *        ChangesStore entry. 
         */
        public void deleteChanges(long checkpointId, long changeBlockId) throws NoSuchElementException {
        	ChangesStore targetChangesStore = null;
        	
        	if (changesStore.containsKey(checkpointId)) {
        		targetChangesStore = changesStore.get(checkpointId);
        		targetChangesStore.deleteChanges(changeBlockId);
        	} else {
        	    throw new NoSuchElementException();
        	}
        }
        
        public long changesStoreReset(long checkpointId) {
        	ChangesStore targetChangesStore = null;
        	long numberOfChanges = 0;
        	
        	if (changesStore.containsKey(checkpointId)) {
        		targetChangesStore = changesStore.get(checkpointId);
        		numberOfChanges = targetChangesStore.resetChangeStore();
        	}
        	
        	return numberOfChanges;
        	
        }
        
        public long changesStoreNextChangeBlockId(long checkpointId) {
        	ChangesStore targetChangesStore = null;
        	long nextBlockId = 0;
        	
        	if (changesStore.containsKey(checkpointId)) {
        		targetChangesStore = changesStore.get(checkpointId);
        		nextBlockId = targetChangesStore.nextChangeBlockId();
        	}

        	return nextBlockId;

        }
        
        public boolean changesStoreHasNextChange(long checkpointId) {
        	ChangesStore targetChangesStore = null;
        	boolean hasChanges = false;
        	
        	if (changesStore.containsKey(checkpointId)) {
        		targetChangesStore = changesStore.get(checkpointId);
        		hasChanges = targetChangesStore.hasNextChange();
        	}
        	
        	return hasChanges;
        }
        
        public Serializable changesStoreNextChange(long checkpointId) throws NoSuchElementException {
        	ChangesStore targetChangesStore = null;
        	Serializable theChange = null;
        	
        	if (changesStore.containsKey(checkpointId)) {
        		targetChangesStore = changesStore.get(checkpointId);
        		theChange = targetChangesStore.nextChange();
                } else {
                    throw new NoSuchElementException();
                }
        	
        	return theChange;
        }
        
}
