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

import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.paxos.ledger.Ledger;

/**
 * A scribe handles the ledger, taking care of its persistence, checkpointing
 * and garbage collection.  <p>  
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public interface Scribe {

    /**
     * Returns the ledger currently held by this scribe. <p>
     * 
     * @return the ledger currently held by this scribe.
     */
    public abstract Ledger getLedger();

    /**
     * Queues for flushing all changes made to the underlying ledger since
     * the last call of this method. <p>
     */
    public abstract void queue();
    
    /**
     * Flushes to persistent storage all queued changes made to the
     * underlying ledger. All changes are grouped in a single list
     * containing all individual changes. This method blocks until the
     * flush is complete. <p>
     * 
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public abstract void flush() throws TreplicaIOException;

}