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
 * This class implements the paxos ledger. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Ledger {

    public static final long NULL_COUNTER = -1;
    public static final long FIRST_COUNTER = 0;
    
    public Ledger() {
    }

    /**
     * Returns the last ballot the owner of this ledger has initiated for a
     * specified decree. If the decree isn't active, it is activated. <p>
     * 
     * @param decreeNumber the decree number.
     * @return the last ballot the owner of this ledger has initiated.
     */
    public Ballot getLastTried(long decreeNumber) {
        return null;
    }
    
    /**
     * Registers the last ballot the owner of this ledger has initiated for a
     * specified decree. If the decree isn't active, it is activated. <p>  
     * 
     * @param decreeNumber the decree number.
     * @param ballot the ballot.
     */
    public void setLastTried(long decreeNumber, Ballot ballot) {
        
    }

    /**
     * Returns the last ballot the owner of this ledger has initiated for
     * all inactive decrees. <p>
     * 
     * @return the last ballot the owner of this ledger has initiated.
     */
    public Ballot getInactiveLastTried() {
        return null;
    }
    
    /**
     * Registers the last ballot the owner of this ledger has initiated for
     * all inactive decrees. <p>
     * 
     * @param ballot the ballot.
     */
    public void setInactiveLastTried(Ballot ballot) {
        
    }
    
    /**
     * Returns the last vote the owner of this ledger has cast for a
     * specified decree. <p> 
     * 
     * @param decreeNumber the decree number.
     * @return the last vote the owner of this ledger has cast;
     *         <code>null</code> if no vote was cast or if the decree
     *         is inactive.
     */
    public Serializable getPrevVote(long decreeNumber) {
        return null;
    }
    
    /**
     * Returns the last vote the owner of this ledger has cast for a
     * specified decree. This method does nothing if the decree is inactive. <p>
     * 
     * @param decreeNumber the decree number.
     * @param vote the vote.
     */
    public void setPrevVote(long decreeNumber, Serializable vote) {
        
    }
    
    /**
     * Returns the current ballot the owner of this ledger has promised to vote,
     * for a specified decree. If the decree isn't active, it is activated. <p>  
     * 
     * @param decreeNumber the decree number.
     * @return the ballot the owner of this ledger has promised to vote.
     */
    public Ballot getNextBallot(long decreeNumber) {
        return null;
    }
    
    /**
     * Registers the current ballot the owner of this ledger has promised to vote,
     * for a specified decree. If the decree isn't active, it is activated. <p>
     * 
     * @param decreeNumber the decree number.
     * @param ballot the ballot.
     */
    public void setNextBallot(long decreeNumber, Ballot ballot) {
        
    }
    
    /**
     * Returns the current ballot the owner of this ledger has promised to vote,
     * for all inactive decrees. <p>
     * 
     * @return the current ballot the owner of this ledger has promised to vote.
     */
    public Ballot getInactiveNextBallot() {
        return null;
    }
    
    /**
     * Registers the current ballot the owner of this ledger has promised to vote,
     * for all inactive decrees. <p>
     * 
     * @param ballot the ballot.
     */
    public void setInactiveNextBallot(Ballot ballot) {
        
    }
    
    /**
     * Returns the winning vote for a decree. <p>
     * 
     * @param decreeNumber the decree number.
     * @return the winning vote for a decree;
     *         <code>null</code> if no vote has won or if the decree
     *         is inactive.
     */
    public Serializable read(long decreeNumber) {
        return null;
    }

    /**
     * Registers the winning vote for a decree. If the decree isn't active,
     * it is activated. <p>
     * 
     * @param decreeNumber the decree number.
     * @param decree the winning vote.
     */
    public void write(long decreeNumber, Serializable decree) {
        
    }
    
    /**
     * Generates a unique ballot higher than all ballots created by previous
     * invocations of this method.
     * 
     * @return a unique ballot higher than all ballots created by previous
     *         invocations of this method.
     */
    public Ballot generateNextBallotNumber() {
       return null; 
    }
    
    /**
     * Returns the number of the last active decree. 
     * @return
     */
    public long lastActiveDecree() {
        return 0;
    }
    
    /**
     * Returns the number of the last written decree. 
     * @return
     */
    public long lastWrittenDecree() {
        return 0;
    }

    /**
     * Indicates if a decree is active.
     * @param decree
     * @return
     */
    public boolean isActive(long decree) {
        return false;
    }
    
    /**
     * Sets next ballot to inactiveBallotNumber, last tried to inactiveLastTried,
     * prev vote to null. decree to null
     * @return
     */
    private long activateDecree() {
        return 0;
    }
}
