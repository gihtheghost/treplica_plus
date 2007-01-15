/*
 * Replica - A Replicated Objects Testbed
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Replica.
 *
 * Replica is free software; you can redistribute it and/or modify it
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

package br.unicamp.replica.paxos;

import java.io.Serializable;

import br.unicamp.replica.ProcessId;

/**
 * This class represents a vote for some decree. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Vote {
    
    private ProcessId id;
    private long counter;
    private Serializable message;

    /**
     * Creates a new vote. <p>
     * 
     * @param id the id of the process proposing this vote.
     * @param counter the counter of this vote, unique for <code>id</code>.
     * @param message the message this vote proposes.
     */
    public Vote(ProcessId id, long counter, Serializable message) {
        this.id = id;
        this.counter = counter;
        this.message = message;
    }

    /**
     * Returns the process proposing this vote. <p>
     * 
     * @return the process proposing this vote.
     */
    public ProcessId getId() {
        return id;
    }

    /**
     * Returns the counter of this vote. <p>
     * 
     * @return the counter of this vote.
     */
    public long getCounter() {
        return counter;
    }

    /**
     * Returns the message this vote proposes. <p>
     * 
     * @return the message this vote proposes.
     */
    public Serializable getMessage() {
        return message;
    }
    
    /**
     * @see Object#equals(Object)
     */
    public boolean equals(Object o) {
        if (o instanceof Vote) {
            Vote vote = (Vote) o;
            return counter == vote.counter && id.equals(vote.id);
        }
        return false;
    }

    /**
     * @see Object#hashCode()
     */
    public int hashCode() {
        return (id.hashCode() << 16) + (int) counter;
    }

}
