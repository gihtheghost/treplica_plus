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

import br.unicamp.treplica.common.TransportId;

/**
 * This class represents a proposal for some decree. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Proposal implements Serializable {
    private static final long serialVersionUID = 1081065065845304412L;
    
    private TransportId id;
    private long counter;
    private byte[][] messages;

    /**
     * Creates a new proposal. A proposal is uniquely identified by the id
     * of the proposing process and a serial counter. A proposal carries
     * a list of application level messages that were locally ordered in
     * the order they appear in the list. <p>
     * 
     * @param id the id of the proposing process.
     * @param counter the counter of this proposal.
     * @param messages the messages of this proposal.
     * @throws NullPointerException if the process id is <code>null</code>. 
     */
    public Proposal(TransportId id, long counter, byte[][] messages) {
        if (id == null) {
            throw new NullPointerException();
        }
        this.id = id;
        this.counter = counter;
        this.messages = messages;
    }

    /**
     * Returns the id of the proposing process. <p>
     * 
     * @return the id of the proposing process.
     */
    public TransportId getId() {
        return id;
    }

    /**
     * Returns the counter of this proposal. <p>
     * 
     * @return the counter of this proposal.
     */
    public long getCounter() {
        return counter;
    }

    /**
     * Returns the messages of this proposal. <p>
     * 
     * @return the messages of this proposal.
     */
    public byte[][] getMessages() {
        return messages;
    }
    
    /* (non-Javadoc)
     * @see Object#equals(Object)
     */
    public boolean equals(Object o) {
        if (o instanceof Proposal) {
            Proposal proposal = (Proposal) o;
            return counter == proposal.counter && id.equals(proposal.id);
        }
        return false;
    }

    /* (non-Javadoc)
     * @see Object#hashCode()
     */
    public int hashCode() {
        return (id.hashCode() << 16) + (int) counter;
    }

    /* (non-Javadoc)
     * @see Object#toString()
     */
    public String toString() {
        return Integer.toHexString(hashCode());
    }
    
}
