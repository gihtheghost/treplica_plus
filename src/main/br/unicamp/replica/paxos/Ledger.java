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

import java.util.ArrayList;

import br.unicamp.replica.ProcessId;


/**
 * This class implements the paxos ledger. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Ledger {

    public static final long NULL_COUNTER = -1;
    public static final long FIRST_COUNTER = 0;
    
    private ProcessId id;
    private long nextBallotCounter;
    private ArrayList decrees;
    private BallotNumber inactiveLastTried;
    private BallotNumber inactiveNextBallot;
    private long lastActiveDecree;
    private long firstUndecidedDecree;
    
    /**
     * Creates a new ledger. <p>
     * 
     * @param id this process id, used to create ballots.
     */
    public Ledger(ProcessId id) {
        this.id = id;
        nextBallotCounter = FIRST_COUNTER;
        decrees = new ArrayList();
        inactiveLastTried = null;
        inactiveNextBallot = null;
        lastActiveDecree = NULL_COUNTER;
        firstUndecidedDecree = FIRST_COUNTER;
    }

    /**
     * Returns the last ballot the owner of this ledger has initiated for a
     * specified decree. If the decree isn't active, it is activated. <p>
     * 
     * @param decreeNumber the decree number.
     * @return the last ballot number the owner of this ledger has initiated.
     */
    public BallotNumber getLastTried(long decreeNumber) {
        activateDecree(decreeNumber);
        return ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).lastTried;
    }
    
    /**
     * Registers the last ballot the owner of this ledger has initiated for a
     * specified decree. If the decree isn't active, it is activated. <p>  
     * 
     * @param decreeNumber the decree number.
     * @param ballot the ballot number.
     */
    public void setLastTried(long decreeNumber, BallotNumber ballot) {
        activateDecree(decreeNumber);
        Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
        decree.lastTried = ballot;
    }

    /**
     * Returns the last ballot the owner of this ledger has initiated for
     * all inactive decrees. <p>
     * 
     * @return the last ballot number the owner of this ledger has initiated.
     */
    public BallotNumber getInactiveLastTried() {
        return inactiveLastTried;
    }
    
    /**
     * Registers the last ballot the owner of this ledger has initiated for
     * all inactive decrees. <p>
     * 
     * @param ballot the ballot number.
     */
    public void setInactiveLastTried(BallotNumber ballot) {
        inactiveLastTried = ballot;
    }
    
    /**
     * Returns the current ballot the owner of this ledger has promised to vote,
     * for a specified decree. If the decree isn't active, it is activated. <p>  
     * 
     * @param decreeNumber the decree number.
     * @return the ballot number the owner of this ledger has promised to vote.
     */
    public BallotNumber getNextBallot(long decreeNumber) {
        activateDecree(decreeNumber);
        return ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).nextBallot;
    }
    
    /**
     * Registers the current ballot the owner of this ledger has promised to vote,
     * for a specified decree. If the decree isn't active, it is activated. <p>
     * 
     * @param decreeNumber the decree number.
     * @param ballot the ballot number.
     */
    public void setNextBallot(long decreeNumber, BallotNumber ballot) {
        activateDecree(decreeNumber);
        Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
        decree.nextBallot = ballot;
    }
    
    /**
     * Returns the current ballot the owner of this ledger has promised to vote,
     * for all inactive decrees. <p>
     * 
     * @return the current ballot number the owner of this ledger has promised to vote.
     */
    public BallotNumber getInactiveNextBallot() {
        return inactiveNextBallot;
    }
    
    /**
     * Registers the current ballot the owner of this ledger has promised to vote,
     * for all inactive decrees. <p>
     * 
     * @param ballot the ballot number.
     */
    public void setInactiveNextBallot(BallotNumber ballot) {
        inactiveNextBallot = ballot;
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
    public Vote getPrevVote(long decreeNumber) {
        Vote vote = null;
        if (isActive(decreeNumber)) {
            vote = ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).prevVote;
        }
        return vote;
    }
    
    /**
     * Returns the last vote the owner of this ledger has cast for a
     * specified decree. This method does nothing if the decree is inactive. <p>
     * 
     * @param decreeNumber the decree number.
     * @param vote the vote.
     */
    public void setPrevVote(long decreeNumber, Vote vote) {
        if (isActive(decreeNumber)) {
            Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
            decree.prevVote = vote;
        }        
    }
    
    /**
     * Returns the winning vote for a decree. <p>
     * 
     * @param decreeNumber the decree number.
     * @return the winning vote for a decree;
     *         <code>null</code> if no vote has won or if the decree
     *         is inactive.
     */
    public Vote read(long decreeNumber) {
        Vote vote = null;
        if (isActive(decreeNumber)) {
            vote = ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).finalVote;
        }
        return vote;
    }

    /**
     * Registers the winning vote for a decree. If the decree isn't active,
     * it is activated. <p>
     * 
     * @param decreeNumber the decree number.
     * @param vote the winning vote.
     */
    public void write(long decreeNumber, Vote vote) {
        activateDecree(decreeNumber);
        Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
        decree.finalVote = vote;
        if (decreeNumber == firstUndecidedDecree) {
            firstUndecidedDecree++;
            while (isActive(firstUndecidedDecree)
                   && ((Decree) decrees.get(
                         decreeNumberToIndex(firstUndecidedDecree))).finalVote
                      != null) {
                firstUndecidedDecree++;
            }
            
        }
    }
    
    /**
     * Generates a unique ballot higher than all ballots created by previous
     * invocations of this method. <p>
     * 
     * @return a unique ballot higher than all ballots created by previous
     *         invocations of this method.
     */
    public BallotNumber generateNextBallotNumber() {
        return new BallotNumber(id, nextBallotCounter++);
    }
    
    /**
     * Generates a unique ballot higher than all ballots created by previous
     * invocations of this method and higher than the provided ballot. <p>
     * 
     * @param ballot the reference ballot. 
     * @return a unique ballot higher than all ballots created by previous
     *         invocations of this method.
     */
    public BallotNumber generateNextBallotNumber(BallotNumber ballot) {
        if (ballot.getCounter() >= nextBallotCounter) {
            nextBallotCounter = ballot.getCounter() + 1;
        }
        return generateNextBallotNumber(); 
    }

    /**
     * Returns the number of the active decree with the highest number. <p>
     *  
     * @return the number of the active decree with the highest number.
     */
    public long lastActiveDecree() {
        return lastActiveDecree;
    }
    
    /**
     * Returns the number of the undecided decree with the lowest number. <p>
     * 
     * @return the number of the undecided decree with the lowest number.
     */
    public long firstUndecidedDecree() {
        return firstUndecidedDecree;
    }

    /**
     * Indicates if a decree is active. <p>
     * 
     * @param decreeNumber the decree number.
     * @return <code>true</code> if the decree is active;
     *         <code>false</code> otherwise.
     */
    public boolean isActive(long decreeNumber) {
        int index = decreeNumberToIndex(decreeNumber);
        return index < decrees.size() && decrees.get(index) != null;
    }
    
    /**
     * Activates a decree, initializing its data to values consistent with
     * previous promises. <p> 
     * 
     * @param decreeNumber the decree number.
     */
    private void activateDecree(long decreeNumber) {
        if (! isActive(decreeNumber)) {
            Decree decree = new Decree();
            decree.lastTried = inactiveLastTried;
            decree.nextBallot = inactiveNextBallot;
            decree.prevVote = null;
            decree.finalVote = null;
            int index = decreeNumberToIndex(decreeNumber);
            for (int i = decrees.size(); i <= index; i++) {
                decrees.add(null);
            }
            decrees.set(index, decree);
            if (decreeNumber > lastActiveDecree) {
                lastActiveDecree = decreeNumber;
            }
        }
    }
    
    /**
     * Converts a decree number to the index in local data structure used
     * to store it. <p>
     *   
     * @param decreeNumber the decree number.
     * @return the index in local data structure used to store a decree.
     */
    private int decreeNumberToIndex(long decreeNumber) {
        return (int) decreeNumber;
    }
    
    /**
     * This class holds the data for a decree. <p>
     */
    protected class Decree {
        protected BallotNumber lastTried;
        protected BallotNumber nextBallot;
        protected Vote prevVote;
        protected Vote finalVote;
    }
}
