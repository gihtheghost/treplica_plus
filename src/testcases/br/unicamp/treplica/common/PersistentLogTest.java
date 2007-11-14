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

package br.unicamp.treplica.common;

import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

import junit.framework.TestCase;
import br.unicamp.treplica.TreplicaTestUtil;

public class PersistentLogTest extends TestCase {

    protected void setUp() {
        assertTrue(TreplicaTestUtil.removeTestDirectory());
        assertTrue(TreplicaTestUtil.createTestDirectory());
    }
    
    protected void tearDown() {
        assertTrue(TreplicaTestUtil.removeTestDirectory());
    }

    public void testWriteEventsNoCheckpoint() throws Exception {
        PersistentLog log = new PersistentLog(TreplicaTestUtil.testDirectory);
        log.writeEvent("event1");
        log.writeEvent("event2");
        ObjectInputStream stream = openStream("0-0.events");
        assertEquals("event1", stream.readObject());
        assertEquals("event2", stream.readObject());
        try {
            stream.readObject();
            fail("Read extra object.");
        } catch (EOFException e) {}
    }
    
    public void testWriteCheckpoint() throws Exception {
        PersistentLog log = new PersistentLog(TreplicaTestUtil.testDirectory);
        log.writeCheckpoint("checkpoint1");
        ObjectInputStream stream = openStream("1.checkpoint");
        assertEquals("checkpoint1", stream.readObject());
    }
    
    private ObjectInputStream openStream(String name) throws IOException {
        String path = TreplicaTestUtil.testDirectory + File.separator + name;
        return new ObjectInputStream(new FileInputStream(path));
    }
    
}
