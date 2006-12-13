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


/**
 * This class ... <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Ledger {

    public Ledger() {
    }

    public long getLastTried(long decreeNumber) {
        return 0;
    }
    
    public void setLastTried(long decreeNumber, long ballotNumber) {
        
    }
    
    public Serializable getPrevVote(long decreeNumber) {
        return null;
    }
    
    public void setPrevVote(long decreeNumber, Serializable vote) {
        
    }
    
    public long getNextBallot(long decreeNumber) {
        return 0;
    }
    
    public void setNextBallot(long decreeNumber, long ballotNumber) {
        
    }
    
    public Serializable read(long decreeNumber) {
        return null;
    }

    public void write(long decreeNumber, Serializable decree) {
        
    }
    
    public long firstFreeDecree() {
        return 0;
    }
    
    public long firstActiveDecree() {
        return 0;
    }
}
