/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License as published by the
 * Free Software Foundation; either version 2 of the License, or (at
 * your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public
 * License along with this program; if not, write to the
 * Free Software Foundation, Inc., 59 Temple Place - Suite 330,
 * Boston, MA 02111-1307, USA.
 */

package br.unicamp.treplica.paxos;

import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;

/**
 * This interface represents a client of the leader election service. This
 * client receives notifications whenever the leader changes. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public interface ElectionClient {

    /**
     * Notifies a change in leadership. <p>
     * 
     * @param newLeader the new leader.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    void leaderChange(ProcessId newLeader) 
        throws TreplicaIOException, TreplicaSerializationException;
    
}
