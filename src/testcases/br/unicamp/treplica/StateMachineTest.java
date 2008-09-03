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

package br.unicamp.treplica;

import java.io.Serializable;
import java.util.LinkedList;

import junit.framework.TestCase;

public class StateMachineTest extends TestCase {

    @Override
    protected void setUp() {
    }
    
    @Override
    protected void tearDown() {
    }

    public void testNoRecovery() throws TreplicaException {
        TestPersistentQueue queue = new TestPersistentQueue();
        StateMachine sm = new StateMachine(new StringBuilder("a"), queue);
        sm.execute(new AppendAction("b"));
        sm.execute(new AppendAction("c"));
        assertEquals("abc", sm.getState().toString());
    }

    public void testRecovery() throws TreplicaException {
        StringBuilder oldState = new StringBuilder("ab");
        LinkedList<Serializable> messages = new LinkedList<Serializable>();
        messages.addLast(new SMMessage(200, new AppendAction("c")));
        messages.addLast(new SMMessage(201, new AppendAction("d")));
        TestPersistentQueue queue = new TestPersistentQueue(oldState, messages);
        StateMachine sm = new StateMachine(new StringBuilder("a"), queue);
        sm.execute(new AppendAction("e"));
        assertEquals("abcde", sm.getState().toString());
    }
    
    public static class AppendAction implements Action, Serializable {
        private static final long serialVersionUID = 464743809653453149L;
        
        private String value;
        
        public AppendAction(String value) {
            this.value = value;
        }
        
        public void executeOn(Object stateMachine) {
            StringBuilder string = (StringBuilder) stateMachine;
            string.append(value);
        }
    }
}
