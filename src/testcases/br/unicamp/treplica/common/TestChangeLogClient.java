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

package br.unicamp.treplica.common;

import java.io.Serializable;
import java.util.ArrayList;

public class TestChangeLogClient implements ChangeLogClient {

    public ArrayList<Serializable> changes = new ArrayList<Serializable>();
    public Serializable lastCheckpoint;
    
    public void processChange(Serializable change) {
    	System.out.println("TestChangeLogClient: change: " + change.toString());
        changes.add(change);
    }

    public void processCheckpoint(Serializable checkpoint) {
    	System.out.println("TestChangeLogClient: checkpoint: " + checkpoint.toString());
        lastCheckpoint = checkpoint;
    }
    
    /*
     * Make public the changes and checkpoints
     * obtained as a result of executing loadLastCheckpoint and
     * loadChangeBlocks on MemoryChangeLog.
     * These methods are not necessary on DiskChangeLog because
     * it has direct access to the file system.
     */
    
    public Serializable readLastCheckpoint() {
    	return lastCheckpoint;
    }
    
    public void clearCheckpoint() {
    	lastCheckpoint = null;
    }
    
    public ArrayList<Serializable> readChanges() {
    	return changes;
    }
    
    public void clearChanges() {
    	changes.clear();
    }
    
}