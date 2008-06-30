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

package br.unicamp.treplica.paxos;

import java.io.Serializable;
import java.util.LinkedList;
import java.util.List;

import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;
import br.unicamp.treplica.common.ChangeLog;
import br.unicamp.treplica.common.ChangeLogClient;
import br.unicamp.treplica.common.DiskChangeLog;
import br.unicamp.treplica.common.MemoryChangeLog;
import br.unicamp.treplica.paxos.ledger.Ledger;
import br.unicamp.treplica.paxos.ledger.LoggingLedger;

/**
 * Stable scribe uses either disk or main memory to implement the persistence of
 * the ledger.
 * <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class StableScribe implements Scribe {

	protected LoggingLedger ledger;
	private ChangeLog log;

	/**
	 * Creates a new disk scribe that manages a ledger identified by the
	 * provided process id and that uses the provided directory for persistence.
	 * <p>
	 * 
	 * @param id
	 *            the ledger process id.
	 * @param stableMedia
	 *            is either the directory or the main memory where this scribe
	 *            will persist the ledger.
	 * @throws TreplicaIOException
	 *             if an I/O error occurs.
	 * @throws TreplicaSerializationException
	 *             if a serialization error occurs.
	 */
	public StableScribe(ProcessId id, String stableMedia)
			throws TreplicaIOException, TreplicaSerializationException {
		ledger = new LoggingLedger(id);
		if (isMemory(stableMedia)) {
			log = new DiskChangeLog();
		} else {
			log = new MemoryChangeLog();
		}
		// Initiate the logging ledger and its corresponding
		// stable memory media: disk or replicated main memory
		log.initChangeLog(stableMedia, new ScribeChangeLogClient());
	}

	/*
	 * (non-Javadoc)
	 * 
	 * @see Scribe#getLedger()
	 */
	public Ledger getLedger() {
		return ledger;
	}

	/*
	 * (non-Javadoc)
	 * 
	 * @see Scribe#flushChanges()
	 */
	public List flushChanges() {
		return ledger.flushLog();
	}

	/*
	 * (non-Javadoc)
	 * 
	 * @see Scribe#writeChanges(List)
	 */
	public void writeChanges(List changes) throws TreplicaIOException {
		if (changes.size() > 0) {
			log.writeChange((LinkedList) changes);
		}
	}

	/*
	 * This method checks the string stableMedia to verify if a path or an IP
	 * has been specified. <p>
	 * 
	 * @param String stableMedia @return boolean true if disk, false for main
	 * memory
	 */
	private boolean isMemory(String stableMedia) {
		return stableMedia.contains(":");
	}

	/**
	 * This class acts as a client to the change log, to participate in
	 * recovery.
	 * <p>
	 * 
	 * @see ChangeLogClient
	 */
	protected class ScribeChangeLogClient implements ChangeLogClient {

		/*
		 * (non-Javadoc)
		 * 
		 * @see ChangeLogClient#processChange(Serializable)
		 */
		public void processChange(Serializable change) {
			ledger.replayLog((LinkedList) change);
		}

		/*
		 * (non-Javadoc)
		 * 
		 * @see ChangeLogClient#processCheckpoint(Serializable)
		 */
		public void processCheckpoint(Serializable checkpoint) {
		}
	}

}
