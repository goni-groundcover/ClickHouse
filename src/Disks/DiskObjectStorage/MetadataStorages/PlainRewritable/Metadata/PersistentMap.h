#pragma once

#include <algorithm>
#include <compare>
#include <cstddef>
#include <initializer_list>
#include <iterator>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <base/types.h>
#include <boost/container/small_vector.hpp>

namespace DB
{

/// Ordered map from strings, whose copies share their entries.
///
/// It is a balanced (AVL) tree of immutable entries: a modification of a map copies only the entries on the path to
/// the modified one, O(log N) of them, and leaves all the other copies of the map intact. A copy of a map is a copy of
/// a pointer. So a snapshot of the metadata may keep the previous contents of a directory for free, and changing
/// N files of a directory one by one does not take O(N^2), no matter who else holds the previous versions.
///
/// The interface follows `std::unordered_map`, except that the values cannot be modified in place. As usual, a
/// modification of a map invalidates its iterators.
template <typename Value>
class PersistentMap
{
public:
    using value_type = std::pair<const std::string, Value>;

private:
    struct Entry;
    using EntryPtr = std::shared_ptr<const Entry>;
    using Nodes = std::vector<typename std::unordered_map<std::string, Value>::node_type>;

    struct Entry
    {
        template <typename... Args>
        Entry(EntryPtr left_, EntryPtr right_, Args &&... args)
            : value(std::forward<Args>(args)...)
            , left(std::move(left_))
            , right(std::move(right_))
            , height(1 + std::max(PersistentMap::height(left), PersistentMap::height(right)))
            , size(1 + PersistentMap::size(left) + PersistentMap::size(right))
        {
        }

        const value_type value;
        const EntryPtr left;
        const EntryPtr right;
        const UInt32 height;
        /// The number of entries in the subtree.
        const UInt32 size;
    };

public:
    /// Iterates in the order of the keys.
    class const_iterator
    {
    public:
        using iterator_category = std::forward_iterator_tag;
        using value_type = PersistentMap::value_type;
        using difference_type = std::ptrdiff_t;
        using pointer = const value_type *;
        using reference = const value_type &;

        const_iterator() = default;

        reference operator*() const { return path.back()->value; }
        pointer operator->() const { return &path.back()->value; }

        const_iterator & operator++()
        {
            const Entry * next = path.back()->right.get();
            path.pop_back();
            descendToFirst(next);
            return *this;
        }

        const_iterator operator++(int)
        {
            auto previous = *this;
            ++*this;
            return previous;
        }

        bool operator==(const const_iterator & other) const { return current() == other.current(); }

    private:
        friend class PersistentMap;

        [[nodiscard]] const Entry * current() const { return path.empty() ? nullptr : path.back(); }

        void descendToFirst(const Entry * entry)
        {
            for (; entry; entry = entry->left.get())
                path.push_back(entry);
        }

        /// The current entry, preceded by its ancestors that have not been visited yet.
        boost::container::small_vector<const Entry *, 16> path;
    };

    PersistentMap() = default;

    /// Building a map from all of its entries at once is cheaper than inserting them one by one.
    /// It is implicit, so that a list of files collected in `std::unordered_map` can be used as is.
    PersistentMap(std::unordered_map<std::string, Value> values) // NOLINT(google-explicit-constructor)
    {
        Nodes nodes;
        nodes.reserve(values.size());
        while (!values.empty())
            nodes.push_back(values.extract(values.begin()));

        std::ranges::sort(nodes, {}, [](const auto & node) -> const std::string & { return node.key(); });
        root = build(nodes, 0, nodes.size());
    }

    PersistentMap(std::initializer_list<value_type> values)
        : PersistentMap(std::unordered_map<std::string, Value>(values))
    {
    }

    [[nodiscard]] bool empty() const { return !root; }
    [[nodiscard]] size_t size() const { return size(root); }

    [[nodiscard]] const_iterator begin() const
    {
        const_iterator it;
        it.descendToFirst(root.get());
        return it;
    }

    [[nodiscard]] const_iterator end() const { return {}; }

    [[nodiscard]] const_iterator find(const std::string & key) const
    {
        const_iterator it;
        const Entry * entry = root.get();
        while (entry)
        {
            const auto order = key <=> entry->value.first;
            if (order > 0)
            {
                entry = entry->right.get();
                continue;
            }

            it.path.push_back(entry);
            if (order == 0)
                return it;
            entry = entry->left.get();
        }
        return {};
    }

    [[nodiscard]] bool contains(const std::string & key) const { return findValue(key) != nullptr; }

    [[nodiscard]] const Value & at(const std::string & key) const
    {
        if (const auto * value = findValue(key))
            return *value;
        throw std::out_of_range("There is no key '" + key + "' in the map");
    }

    /// Returns nullptr if there is no such key.
    [[nodiscard]] const Value * findValue(const std::string & key) const
    {
        const Entry * entry = root.get();
        while (entry)
        {
            const auto order = key <=> entry->value.first;
            if (order == 0)
                return &entry->value.second;
            entry = order < 0 ? entry->left.get() : entry->right.get();
        }
        return nullptr;
    }

    /// Does nothing and returns false if there is such a key already.
    bool emplace(std::string key, Value value)
    {
        if (contains(key))
            return false;

        root = insert(root, std::move(key), std::move(value));
        return true;
    }

    void insert_or_assign(std::string key, Value value)
    {
        root = insert(root, std::move(key), std::move(value));
    }

    /// Returns the number of removed entries.
    size_t erase(const std::string & key)
    {
        if (!contains(key))
            return 0;

        root = remove(root, key);
        return 1;
    }

private:
    static UInt32 height(const EntryPtr & entry) { return entry ? entry->height : 0; }
    static UInt32 size(const EntryPtr & entry) { return entry ? entry->size : 0; }

    /// The arguments are the ones of the constructor of `value_type`.
    template <typename... Args>
    static EntryPtr make(EntryPtr left, EntryPtr right, Args &&... args)
    {
        return std::make_shared<const Entry>(std::move(left), std::move(right), std::forward<Args>(args)...);
    }

    /// The same as `make`, but the heights of the subtrees may differ by two, which is the most that a single
    /// modification of a balanced tree leads to.
    static EntryPtr makeBalanced(const EntryPtr & left, const EntryPtr & right, const value_type & value)
    {
        if (height(left) > height(right) + 1)
        {
            if (height(left->left) >= height(left->right))
                return make(left->left, make(left->right, right, value), left->value);

            const auto & pivot = left->right;
            return make(make(left->left, pivot->left, left->value), make(pivot->right, right, value), pivot->value);
        }

        if (height(right) > height(left) + 1)
        {
            if (height(right->right) >= height(right->left))
                return make(make(left, right->left, value), right->right, right->value);

            const auto & pivot = right->left;
            return make(make(left, pivot->left, value), make(pivot->right, right->right, right->value), pivot->value);
        }

        return make(left, right, value);
    }

    /// Replaces the value if there is such a key already.
    static EntryPtr insert(const EntryPtr & entry, std::string && key, Value && value)
    {
        if (!entry)
            return make(nullptr, nullptr, std::move(key), std::move(value));

        const auto order = key <=> entry->value.first;
        if (order < 0)
            return makeBalanced(insert(entry->left, std::move(key), std::move(value)), entry->right, entry->value);
        if (order > 0)
            return makeBalanced(entry->left, insert(entry->right, std::move(key), std::move(value)), entry->value);
        return make(entry->left, entry->right, std::move(key), std::move(value));
    }

    /// The key must exist.
    static EntryPtr remove(const EntryPtr & entry, const std::string & key)
    {
        const auto order = key <=> entry->value.first;
        if (order < 0)
            return makeBalanced(remove(entry->left, key), entry->right, entry->value);
        if (order > 0)
            return makeBalanced(entry->left, remove(entry->right, key), entry->value);

        if (!entry->left)
            return entry->right;
        if (!entry->right)
            return entry->left;

        const Entry * successor = entry->right.get();
        while (successor->left)
            successor = successor->left.get();
        return makeBalanced(entry->left, remove(entry->right, successor->value.first), successor->value);
    }

    /// The nodes must be sorted by key.
    static EntryPtr build(Nodes & nodes, size_t begin, size_t end)
    {
        if (begin == end)
            return nullptr;

        const size_t middle = begin + (end - begin) / 2;
        auto left = build(nodes, begin, middle);
        auto right = build(nodes, middle + 1, end);
        return make(std::move(left), std::move(right), std::move(nodes[middle].key()), std::move(nodes[middle].mapped()));
    }

    EntryPtr root;
};

}
