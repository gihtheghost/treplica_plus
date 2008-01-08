/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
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

import br.unicamp.treplica.common.Transport;

/**
 * The secretary implements an I/O helper object that concentrates and orders
 * I/O operations. The purpose of this class is to take costly I/O out
 * of the main synchronization block of the algorithm, allowing operation
 * grouping and operation parallelism. Specifically, it will persist ledger
 * changes, send protocol messages and deliver application messages. <p>
 * 
 * FIXME: Finish
 * Ledger changes are the synchronyzation point of this class... <p>  
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Secretary  {

    private Transport transport;
    
    /**
     * Creates a new secretary that sends messages through the provided
     * transport. <p>
     * 
     * @param transport the transport to send messages.
     */
    public Secretary(Transport transport) {
        this.transport = transport;
    }
    
    /**
     * Queue a protocol message send, to be performed when the secretary
     * flushes the next batch of ledger changes. <p>
     * 
     * @param message
     */
    public void queueMessage(Serializable message) {
        
    }
    
    /**
     * Queue a application message delivery, to be performed when the secretary
     * flushes the next batch of ledger changes. <p>
     * 
     * @param message
     */
    public void queueDelivery(Serializable message) {
        
    }
    
    /**
     * Flushes the changes of the provided ledger, dequeues and performs all
     * actions queued up to now. <p>
     * 
     * @param ledger the ledger containing the changes to be flushed.
     */
    public void flush(Ledger ledger) {
        
    }
}
