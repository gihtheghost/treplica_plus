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
import br.unicamp.treplica.TreplicaSerializationException;
import br.unicamp.treplica.common.TransportId;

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
    void leaderChange(TransportId newLeader) 
        throws TreplicaIOException, TreplicaSerializationException;
    
}
