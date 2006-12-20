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

import java.util.HashMap;
import java.util.HashSet;

import br.unicamp.replica.ProcessId;

/**
 * This class holds the volatile data about an election. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Election {
    
    public final static int WAITING_PREV_VOTE = 0;
    public final static int WAITING_VOTED = 1;
    
    private int state;
    private long lastTimestamp;
    private HashSet lastVoteQuorum;
    private Ballot latestBallot;
    private Vote winningVote;
    private HashMap votedQuorum;
    
    public Election() {
        state = WAITING_PREV_VOTE;
        lastVoteQuorum = new HashSet();
        latestBallot = null;
        winningVote = null;
        votedQuorum = new HashMap();
        setLastTimestamp();
    }
    
    private void setLastTimestamp() {
        lastTimestamp = System.currentTimeMillis();
    }
    
    public long getLastTimestamp() {
        return lastTimestamp;
    }

    public int getState() {
        return state;
    }

    public void setState(int state) {
        this.state = state;
    }

    public void registerLastVote(Ballot ballot, ProcessId process, Vote vote) {
        if (lastVoteQuorum.add(process)) {
            if (latestBallot == null || latestBallot.compareTo(ballot) < 0) {
                latestBallot = ballot;
                winningVote = vote;
            }
            setLastTimestamp();
        } 
    }

    public int receivedLastVote() {
        return lastVoteQuorum.size();
    }
    
    public Vote winningVote() {
        return winningVote;
    }
}
