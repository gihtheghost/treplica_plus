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

import java.util.Iterator;
import java.util.ArrayList;
import java.io.Serializable;

import br.unicamp.treplica.TreplicaException;

public class LogEntry {

	private long checkpointIdentifier;
		
	private Serializable checkpoint;
	
	private long changesCounter;
	
	private ArrayList<ChangeEntry> changeLog;
	
	LogEntry() {
		checkpointIdentifier = -1;
		checkpoint = null;
		changesCounter = 0;
		changeLog = new ArrayList<ChangeEntry>();
		changeLog.clear();
	}
	
	public void setCheckpointId(long checkpointIdentifier) {
		this.checkpointIdentifier = checkpointIdentifier; 
	}
	
	public long getCheckpointId() {
		return checkpointIdentifier;
	}
	
	public long readChangesCounter() {
		return changesCounter;
	}
	
	public Serializable readCheckpoint(long cId) throws TreplicaException {
		if (checkpointIdentifier != cId) throw new TreplicaException();
		return checkpoint;
	}
	
	public void writeCheckpoint(long cId, Serializable chkpt) {
		checkpointIdentifier = cId;
		checkpoint = chkpt;
	}

	public void writeChange(long changeIdentifier, Serializable change) {
		changesCounter++;
		changeLog.add(new ChangeEntry(changeIdentifier, change));
	}

	public void addChange(long changeIdentifier, Serializable change) {
		writeChange(changeIdentifier, change);
	}

	public Serializable readChange(long changeIdentifier) throws TreplicaException {
        Iterator<ChangeEntry> i = changeLog.iterator();
        ChangeEntry change = null;
        while (i.hasNext() && change == null) {
        	ChangeEntry c = i.next();
        	if (c.getChangeId() == changeIdentifier) change = c;
        }
        if (change == null) throw new TreplicaException();
        return change.readChange();
	}
	
	public Serializable readLastChange() throws TreplicaException {
		Iterator<ChangeEntry> i = changeLog.iterator();
		ChangeEntry c = null;
		long sentinelIndex = -1;
		while (i.hasNext()) {
			c = i.next();
			if (c.getChangeId() > sentinelIndex) {
				sentinelIndex = c.getChangeId();
			}
		}
		if (c == null) throw new TreplicaException();
		return c.readChange();
	}

	public Serializable removeChange(long changeIdentifier) throws TreplicaException {
		Iterator<ChangeEntry> i = changeLog.iterator();
	        ChangeEntry change = null;
	        while (i.hasNext() && change == null) {
	                ChangeEntry c = i.next();
	                if (c.getChangeId() == changeIdentifier) change = c;
	        }
	        if (change == null) throw new TreplicaException();
	        changesCounter--; i.remove();
	        return change.readChange();
	}

	
	private class ChangeEntry {
		
		private long changeIdentifier;
		private Serializable change;
		
		ChangeEntry(long changeIdentifier, Serializable change) {
			this.changeIdentifier = changeIdentifier;
			this.change = change;
		}
		
		public void writeChange(Serializable c) {
			this.change = c;
		}
		
		public Serializable readChange() {
			return change;
		}
		
		public void setChangeId(long changeIdentifier) {
			this.changeIdentifier = changeIdentifier;
		}
		
		public long getChangeId() {
			return changeIdentifier;
		}

	}
	}
