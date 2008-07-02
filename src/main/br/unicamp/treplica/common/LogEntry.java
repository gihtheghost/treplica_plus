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
	
	public Serializable readCheckpoint(long checkpointIdentifier) throws TreplicaException {
		if (this.checkpointIdentifier != checkpointIdentifier) throw new TreplicaException();
		return checkpoint;
	}
	
	public void writeCheckpoint(long checkpointIdentifier, Serializable checkpoint) {
		this.checkpointIdentifier = checkpointIdentifier;
		this.checkpoint = checkpoint;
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
        boolean found = false;
        ChangeEntry c = null;
        while (i.hasNext() && !found) {
        	c = (ChangeEntry) i.next();
        	if (c.getChangeId() == changeIdentifier) found = true;
        }
        if (!found) throw new TreplicaException();
        return c.readChange();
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
	        boolean found = false;
	        ChangeEntry c = null;
	        while (i.hasNext() && !found) {
	        	c = (ChangeEntry) i.next();
	        	if (c.getChangeId() == changeIdentifier) found = true;
	        }
	        if (!found) throw new TreplicaException();
	        changesCounter--; i.remove();
	        return c.readChange();
	        
	}

	
	private class ChangeEntry {
		
		private long changeIdentifier;
		private Serializable change;
		
		ChangeEntry(long changeIdentifier, Serializable change) {
			this.changeIdentifier = changeIdentifier;
			this.change = change;
		}
		
		public void writeChange(Serializable change) {
			this.change = change;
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
