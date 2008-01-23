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

import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;
import br.unicamp.treplica.common.ChangeLog;
import br.unicamp.treplica.common.ChangeLogClient;
import br.unicamp.treplica.paxos.ledger.Ledger;
import br.unicamp.treplica.paxos.ledger.LoggingLedger;

/**
 * The scribe handles the ledger, taking care of its persistence, 
 * checkpointing and (FIXME: in the future) garbage collection.  <p>  
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Scribe {

    protected LoggingLedger ledger;
    private ChangeLog log;
    
    /**
     * Creates a new scribe that has a ledger identified by the provided
     * process id and that uses the provided directory for persistence. <p>
     * 
     * @param id the ledger process id.
     * @param directory the directory where this scribe will persist the ledger.
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     */
    public Scribe(ProcessId id, String directory)
            throws TreplicaIOException, TreplicaSerializationException {
        ledger = new LoggingLedger(id);
        log = new ChangeLog(directory, new ScribeChangeLogClient());
    }
    
    /**
     * Returns the ledger currently held by this scribe. <p>
     * 
     * @return the ledger currently held by this scribe.
     */
    public Ledger getLedger() {
        return ledger;
    }

    /**
     * Flushes to disk all the changes made to the underlying ledger since
     * the last call to this method. All changes are grouped in a single list
     * containing all individual changes. <p>  
     * 
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public void flush() throws TreplicaIOException {
        LinkedList changes = ledger.flushLog();
        log.writeChange(changes);
    }
    
    /**
     * Saves a checkpoint of the current state of the ledger and the
     * associated state in the persistent state holder. <p>
     * FIXME: this isn't right.
     */
    public void saveCheckpoint() {
        
    }

    /**
     * This class acts as a client to the change log, to participate in
     * recovery. <p>
     * 
     * @see ChangeLogClient
     */
    protected class ScribeChangeLogClient implements ChangeLogClient {
        
        /* (non-Javadoc)
         * @see ChangeLogClient#processChange(Serializable)
         */
        public void processChange(Serializable change) {
            ledger.replayLog((LinkedList) change);
        }

        /* (non-Javadoc)
         * @see ChangeLogClient#processCheckpoint(Serializable)
         */
        public void processCheckpoint(Serializable checkpoint) {
        }
    }
}
