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

import java.util.LinkedList;
import java.util.List;

import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.common.TransportId;
import br.unicamp.treplica.paxos.ledger.Ledger;
import br.unicamp.treplica.paxos.ledger.TransientLedger;

/**
 * This class implements a test scribe, that won't try to make its changes
 * persistent.  <p>  
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class TestScribe implements Scribe {

    private Ledger ledger;
    
    public TestScribe(TransportId id) {
        ledger = new TransientLedger(id);
    }
    
    /* (non-Javadoc)
     * @see Scribe#getLedger()
     */
    public Ledger getLedger() {
        return ledger;
    }

    /* (non-Javadoc)
     * @see Scribe#flushChanges()
     */
    public List flushChanges() {
        return new LinkedList();
    }

    /* (non-Javadoc)
     * @see Scribe#writeChanges(List)
     */
    public void writeChanges(List changes) throws TreplicaIOException {
    }

}
