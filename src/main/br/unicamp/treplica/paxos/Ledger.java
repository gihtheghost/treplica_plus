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

import java.util.ArrayList;

import br.unicamp.treplica.ProcessId;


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
    private long lastDecidedDecree;
    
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
        lastDecidedDecree = NULL_COUNTER;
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
     * Returns the winning proposal for a decree. This method returns 
     * <code>null</code> when the decree is undecided, however it also
     * returns <code>null</code> when the <code>null</code> proposal
     * is decided. To discover is a decree is decided use the
     * <code>isDecided(long)</code> method. <p>
     * 
     * @param decreeNumber the decree number.
     * @return the winning proposal for a decree;
     *         <code>null</code> if no vote has won, if the decree
     *         is inactive or if the <code>null</code> proposal was decided.
     * @see Ledger#isDecided(long)
     */
    public Proposal read(long decreeNumber) {
        Proposal proposal = null;
        if (isActive(decreeNumber)) {
            proposal = ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).finalProposal;
        }
        return proposal;
    }

    /**
     * Registers the winning vote for a decree. If the decree isn't active,
     * it is activated. <p>
     * 
     * @param decreeNumber the decree number.
     * @param proposal the winning proposal.
     */
    public void write(long decreeNumber, Proposal proposal) {
        activateDecree(decreeNumber);
        Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
        decree.finalProposal = proposal;
        decree.isDecided = true;
        if (decreeNumber == firstUndecidedDecree) {
            firstUndecidedDecree++;
            while (isDecided(firstUndecidedDecree)) {
                firstUndecidedDecree++;
            }
        }
        if (decreeNumber > lastDecidedDecree) {
            lastDecidedDecree = decreeNumber;
        }
    }
    
    /**
     * Generates a unique classic ballot number higher than all ballots created
     * by previous invocations of this method. <p>
     * 
     * @return a unique classic ballot number.
     */
    public BallotNumber generateNextClassicBallotNumber() {
        return new BallotNumber(id, nextBallotCounter++);
    }
    
    /**
     * Generates a unique fast ballot number higher than all ballots created
     * by previous invocations of this method. <p>
     * 
     * @return a unique fast ballot number.
     */
    public BallotNumber generateNextFastBallotNumber() {
        return new BallotNumber(id, nextBallotCounter++, true);
    }
    
    /**
     * Ensures that the next ballot number generated will be higher than all
     * ballots created and higher than the provided ballot. <p>
     * 
     * @param ballot the reference ballot. 
     */
    public void ensureHigherBallotNumber(BallotNumber ballot) {
        if (ballot.getCounter() >= nextBallotCounter) {
            nextBallotCounter = ballot.getCounter() + 1;
        }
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
     * Returns the number of the decided decree with the highest number. <p>
     * 
     * @return the number of the decided decree with the highest number.
     */
    public long lastDecidedDecree() {
        return lastDecidedDecree;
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
     * Indicates is a decree is decided. <p>
     * 
     * @param decreeNumber the decree number.
     * @return <code>true</code> if the decree is decided;
     *         <code>false</code> otherwise.
     */
    public boolean isDecided(long decreeNumber) {
        boolean decided = false;
        if (isActive(decreeNumber)) {
            decided = ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).isDecided;
        }
        return decided;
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
            decree.finalProposal = null;
            decree.isDecided = false;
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
        protected Proposal finalProposal;
        protected boolean isDecided;
    }
}
