/*
 * Treplica - Paxos-based Replication Middleware
 *
 * Copyright © 2010-2022 Gustavo Maciel Dias Vieira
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

import br.unicamp.treplica.paxos.ledger.LoggingLedger;

/**
 * This class holds all data required to restore a Paxos persistent queue
 * instance. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class PaxosCheckpoint implements Serializable {
    private static final long serialVersionUID = 1L;
    
    public LoggingLedger ledger;
    public Serializable application;
    public LinkedList<byte[]> deliveryQueue;
    public long nextToDeliver;

    /**
     * Creates a checkpoint. <p>
     * 
     * @param ledger the ledger of this checkpoint.
     * @param application the application of this checkpoint.
     * @param deliveryQueue the message delivery queue.
     * @param nextToDeliver the next decree to be delivered.
     */
    public PaxosCheckpoint(LoggingLedger ledger, Serializable application,
            LinkedList<byte[]> deliveryQueue, long nextToDeliver) {
        this.ledger = ledger;
        this.application = application;
        this.deliveryQueue = deliveryQueue;
        this.nextToDeliver = nextToDeliver;
    }
    
}
