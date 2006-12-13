/*
 * Replica - A Replicated Objects Testbed
 *
 * Copyright © 2006 Gustavo Maciel Dias Vieira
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
 * This class implements a paxos ballot number. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Ballot implements Serializable, Comparable {
    private static final long serialVersionUID = -362042029001804396L;
    
    private ProcessId id;
    private long counter;

    /**
     * Creates a new ballot number. <p>
     * 
     * @param id the id of this process.
     * @param counter the local counter.
     */
    public Ballot(ProcessId id, long counter) {
        this.id = id;
        this.counter = counter;
    }

    /**
     * @see Object#equals(Object)
     */
    public boolean equals(Object o) {
        if (o instanceof Ballot) {
            Ballot ballot = (Ballot) o;
            return id.equals(ballot.id) && 
                   counter == ballot.counter;
        }
        return false;
    }

    /**
     * @see java.lang.Comparable#compareTo(java.lang.Object)
     */
    public int compareTo(Object o) {
        Ballot ballot = (Ballot) o;
        int compare = id.compareTo(ballot.id);
        if (compare != 0) {
            return compare;
        }
        if (counter > ballot.counter) {
            return 1;
        } else if (counter < ballot.counter) {
            return -1;
        }
        return 0;
    }

    public String toString() {
        return id + "|" + counter;
    }
    
}
