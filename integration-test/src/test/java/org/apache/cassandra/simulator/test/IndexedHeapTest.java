/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.simulator.test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Random;

import io.netty.util.internal.DefaultPriorityQueue;
import io.netty.util.internal.PriorityQueueNode;
import org.apache.cassandra.simulator.utils.IndexedHeap;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class IndexedHeapTest
{
    /**
     * A node that can sit in two heaps at once, keeping one index for each, the way Action does.
     */
    private static class Node implements IndexedHeap.Node
    {
        final int key;
        final String name;
        IndexedHeap<?> first, second;
        int firstIndex = -1, secondIndex = -1;

        Node(int key, String name)
        {
            this.key = key;
            this.name = name;
        }

        void addTo(IndexedHeap<Node> heap)
        {
            first = heap;
            heap.add(this);
        }

        void saveIn(IndexedHeap<Node> heap)
        {
            second = heap;
            heap.add(this);
        }

        @Override
        public int heapIndex(IndexedHeap<?> heap)
        {
            if (heap == first) return firstIndex;
            else if (heap == second) return secondIndex;
            else return -1;
        }

        @Override
        public void heapIndex(IndexedHeap<?> heap, int index)
        {
            if (heap == first) firstIndex = index;
            else if (heap == second) secondIndex = index;
            else throw new IllegalStateException();
        }

        @Override
        public String toString()
        {
            return name;
        }
    }

    private static final Comparator<Node> BY_KEY = Comparator.comparingInt(n -> n.key);

    private static List<Node> drain(IndexedHeap<Node> heap)
    {
        List<Node> out = new ArrayList<>();
        while (!heap.isEmpty())
            out.add(heap.poll());
        return out;
    }

    @Test
    public void pollsInKeyOrder()
    {
        Random random = new Random(1);
        IndexedHeap<Node> heap = new IndexedHeap<>(BY_KEY, 0);
        for (int i = 0; i < 1000; ++i)
            new Node(random.nextInt(), "n" + i).addTo(heap);
        assertEquals(1000, heap.size());

        int prev = Integer.MIN_VALUE;
        for (Node node : drain(heap))
        {
            assertTrue(node.key >= prev);
            assertEquals(-1, node.firstIndex);
            prev = node.key;
        }
        assertNull(heap.poll());
        assertNull(heap.peek());
    }

    /**
     * Pins the order of equal keys. It follows from the shape of the heap alone, and schedules replayed
     * from a seed depend on it, so it must not change.
     */
    @Test
    public void equalKeysKeepNettyOrder()
    {
        IndexedHeap<Node> heap = new IndexedHeap<>(BY_KEY, 2);
        Node a = new Node(0, "a"), b = new Node(0, "b"), c = new Node(0, "c"), d = new Node(0, "d");
        for (Node node : Arrays.asList(a, b, c, d))
            node.addTo(heap);
        assertEquals(Arrays.asList(a, d, c, b), drain(heap));

        Node e = new Node(0, "e");
        for (Node node : Arrays.asList(a, b, c, d, e))
            node.addTo(heap);
        // the last node of the array takes the place of the removed one
        assertTrue(heap.remove(b));
        assertEquals(Arrays.asList(a, e, c, d), new ArrayList<>(heap));
        assertEquals(Arrays.asList(a, d, c, e), drain(heap));
    }

    @Test
    public void removesByNode()
    {
        IndexedHeap<Node> heap = new IndexedHeap<>(BY_KEY, 4);
        List<Node> nodes = new ArrayList<>();
        Random random = new Random(2);
        for (int i = 0; i < 200; ++i)
        {
            Node node = new Node(random.nextInt(50), "n" + i);
            nodes.add(node);
            node.addTo(heap);
        }

        List<Node> kept = new ArrayList<>();
        for (int i = 0; i < nodes.size(); ++i)
        {
            Node node = nodes.get(i);
            if (i % 3 != 0)
            {
                kept.add(node);
                continue;
            }
            assertTrue(heap.remove(node));
            assertEquals(-1, node.firstIndex);
            assertFalse(heap.contains(node));
            // a second removal finds nothing
            assertFalse(heap.remove(node));
        }

        assertEquals(kept.size(), heap.size());
        // every remaining node still knows where it is
        List<Node> inArrayOrder = new ArrayList<>(heap);
        for (Node node : kept)
            assertSame(node, inArrayOrder.get(node.firstIndex));

        int prev = Integer.MIN_VALUE;
        List<Node> drained = drain(heap);
        assertEquals(kept.size(), drained.size());
        for (Node node : drained)
        {
            assertTrue(node.key >= prev);
            prev = node.key;
        }

        assertFalse(heap.remove(new Node(0, "stranger")));
        assertFalse(heap.remove("not a node"));
    }

    @Test
    public void clearResetsIndexes()
    {
        IndexedHeap<Node> heap = new IndexedHeap<>(BY_KEY, 2);
        List<Node> nodes = new ArrayList<>();
        for (int i = 0; i < 10; ++i)
        {
            Node node = new Node(10 - i, "n" + i);
            nodes.add(node);
            node.addTo(heap);
            assertTrue(node.firstIndex >= 0);
        }

        heap.clear();
        assertTrue(heap.isEmpty());
        for (Node node : nodes)
            assertEquals(-1, node.firstIndex);

        // a cleared node can be added again
        nodes.get(0).addTo(heap);
        assertSame(nodes.get(0), heap.peek());
    }

    @Test
    public void nodeInTwoHeaps()
    {
        IndexedHeap<Node> ascending = new IndexedHeap<>(BY_KEY, 2);
        IndexedHeap<Node> descending = new IndexedHeap<>(BY_KEY.reversed(), 2);
        List<Node> nodes = new ArrayList<>();
        for (int i = 0; i < 20; ++i)
        {
            Node node = new Node(i, "n" + i);
            nodes.add(node);
            node.addTo(ascending);
            node.saveIn(descending);
        }

        assertSame(nodes.get(0), ascending.peek());
        assertSame(nodes.get(19), descending.peek());

        // leaving one heap does not disturb the index held for the other
        Node lowest = ascending.poll();
        assertEquals(-1, lowest.firstIndex);
        assertTrue(lowest.secondIndex >= 0);
        assertTrue(descending.contains(lowest));
        assertFalse(ascending.contains(lowest));

        assertTrue(descending.remove(lowest));
        assertEquals(-1, lowest.secondIndex);

        assertEquals(19, ascending.size());
        assertEquals(19, descending.size());
        assertEquals(nodes.subList(1, 20), drain(ascending));
        List<Node> reversed = drain(descending);
        for (int i = 0; i < 19; ++i)
            assertSame(nodes.get(19 - i), reversed.get(i));
    }

    /**
     * Runs one seeded sequence of add, poll and remove, with many equal keys, against IndexedHeap and
     * Netty's DefaultPriorityQueue side by side, and requires the same array order after every step.
     */
    @Test
    public void matchesNettyArrayOrder()
    {
        class Both extends Node implements PriorityQueueNode
        {
            int nettyIndex = INDEX_NOT_IN_QUEUE;

            Both(int key, String name)
            {
                super(key, name);
            }

            @Override
            public int priorityQueueIndex(DefaultPriorityQueue<?> queue)
            {
                return nettyIndex;
            }

            @Override
            public void priorityQueueIndex(DefaultPriorityQueue<?> queue, int i)
            {
                nettyIndex = i;
            }
        }

        IndexedHeap<Node> heap = new IndexedHeap<>(BY_KEY, 2);
        DefaultPriorityQueue<Both> netty = new DefaultPriorityQueue<>(BY_KEY::compare, 2);
        List<Both> present = new ArrayList<>();
        Random random = new Random(3);
        for (int i = 0; i < 5000; ++i)
        {
            int op = random.nextInt(4);
            if (present.isEmpty() || op < 2)
            {
                Both node = new Both(random.nextInt(8), "n" + i);
                node.addTo(heap);
                netty.add(node);
                present.add(node);
            }
            else if (op == 2)
            {
                Node polled = heap.poll();
                assertSame(netty.poll(), polled);
                present.remove(polled);
            }
            else
            {
                Both node = present.remove(random.nextInt(present.size()));
                assertTrue(heap.remove(node));
                assertTrue(netty.removeTyped(node));
            }
            assertEquals(new ArrayList<Node>(netty), new ArrayList<>(heap));
        }
    }
}
