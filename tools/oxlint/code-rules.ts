import { defineRule, eslintCompatPlugin, type Comment, type Context, type ESTree } from "@oxlint/plugins";

const COPIES = ["map", "filter", "flatMap", "flat", "toReversed", "toSpliced"];
const AMBIGUOUS_COPIES = ["slice", "concat"];
const ARRAY_ONLY = ["map", "filter", "flatMap", "flat", "toReversed", "toSpliced", "toSorted", "join", "reduce", "reduceRight", "some", "every", "find", "findIndex", "findLast", "findLastIndex", "forEach"];
const IN_PLACE = ["sort", "reverse", "fill", "push", "unshift", "splice", "copyWithin"];
const COLLECTIONS = ["Set", "Map"];
const ITERATING_CALLS = ["Object.fromEntries", "Array.from"];
const WRAPPERS = ["ChainExpression", "ParenthesizedExpression", "TSAsExpression", "TSSatisfiesExpression", "TSNonNullExpression"];
const BLOCKS = ["BlockStatement", "Program", "StaticBlock"];
const FUNCTIONS = ["FunctionDeclaration", "FunctionExpression", "ArrowFunctionExpression"];
const LOOPS = ["ForStatement", "ForInStatement", "ForOfStatement", "WhileStatement", "DoWhileStatement"];

function copyName(node: ESTree.Node, namespaces: readonly string[]): string | null {
	if (node.type === "ArrayExpression") return node.elements.some((element) => element?.type === "SpreadElement") ? "[...]" : null;
	if (node.type !== "CallExpression" || node.callee.type !== "MemberExpression" || node.callee.computed || node.callee.property.type !== "Identifier")
		return null;
	const receiver = node.callee.object;
	const name = node.callee.property.name;
	if (receiver.type === "Identifier" && receiver.name === "Array") return name === "from" ? "Array.from" : null;
	if (receiver.type === "Identifier" && namespaces.includes(receiver.name)) return null;
	return COPIES.includes(name) || AMBIGUOUS_COPIES.includes(name) ? name : null;
}

function unwrapped(node: ESTree.Node): ESTree.Node {
	while (WRAPPERS.includes(node.parent.type)) node = node.parent;
	return node;
}

function onlyRead(context: Context, value: ESTree.Node): ESTree.Node | null {
	const declarator = value.parent;
	if (declarator.type !== "VariableDeclarator" || declarator.id.type !== "Identifier" || declarator.parent.kind !== "const") return null;
	const block = declarator.parent.parent;
	if (!BLOCKS.includes(block.type)) return null;
	let read: ESTree.Node | null = null;
	for (const reference of context.sourceCode.getDeclaredVariables(declarator)[0].references) {
		if (!reference.isRead()) continue;
		if (read !== null) return null;
		read = unwrapped(reference.identifier);
	}
	if (read === null) return null;
	let child = read;
	while (child.parent !== block) {
		const parent = child.parent;
		if (FUNCTIONS.includes(parent.type)) return null;
		if (LOOPS.includes(parent.type) && !(parent.type === "ForOfStatement" && parent.right === child)) return null;
		child = parent;
	}
	return block.body[block.body.indexOf(declarator.parent) + 1] === child ? read : null;
}

function consumerName(value: ESTree.Node, ambiguous: boolean, snapshot: boolean, lone: boolean): string | null {
	const parent = value.parent;
	if (parent.type === "MemberExpression" && parent.object === value) {
		if (parent.computed) return ambiguous ? null : "[index]";
		const name = parent.property.type === "Identifier" ? parent.property.name : "";
		if (IN_PLACE.includes(name)) return null;
		return ambiguous && !ARRAY_ONLY.includes(name) ? null : name;
	}
	if (ambiguous) return null;
	if (parent.type === "VariableDeclarator" && parent.id.type === "ArrayPattern") return "destructuring";
	if (parent.type === "AssignmentExpression" && parent.left.type === "ArrayPattern") return "destructuring";
	if (lone) return null;
	if (parent.type === "ForOfStatement" && parent.right === value) return snapshot ? null : "for…of";
	if (parent.type === "SpreadElement") return "a spread";
	if (parent.type === "NewExpression" && parent.callee.type === "Identifier" && COLLECTIONS.includes(parent.callee.name))
		return `new ${parent.callee.name}`;
	if (
		parent.type === "CallExpression" &&
		parent.arguments[0] === value &&
		parent.callee.type === "MemberExpression" &&
		parent.callee.object.type === "Identifier" &&
		parent.callee.property.type === "Identifier"
	) {
		const call = `${parent.callee.object.name}.${parent.callee.property.name}`;
		if (ITERATING_CALLS.includes(call)) return call;
	}
	return null;
}

const noArrayCopyChainsRule = defineRule({
	meta: {
		type: "problem",
		docs: {
			description: "An array copy that is only read by another array step, loop, spread or collection should be one loop over its source.",
		},
		messages: {
			chain: "`{{copy}}` makes an array that only `{{consumer}}` reads: build the result in one loop over the source instead.",
		},
	},
	create(context) {
		const namespaces: string[] = [];
		const check = (node: ESTree.CallExpression | ESTree.ArrayExpression) => {
			const copy = copyName(node, namespaces);
			if (copy === null) return;
			const ambiguous = AMBIGUOUS_COPIES.includes(copy);
			const snapshot = node.type === "ArrayExpression" ? node.elements.length === 1 : copy === "Array.from" && node.arguments.length === 1;
			const value = unwrapped(node);
			const read = onlyRead(context, value);
			const consumer =
				read === null
					? consumerName(value, ambiguous, snapshot, snapshot && node.type === "ArrayExpression")
					: consumerName(read, ambiguous, snapshot, false);
			if (consumer !== null) context.report({ node, messageId: "chain", data: { copy, consumer } });
		};
		return {
			ImportDeclaration(node) {
				const effect = /^@?effect(\/|$)/.test(node.source.value);
				for (const specifier of node.specifiers)
					if (effect || specifier.type === "ImportNamespaceSpecifier") namespaces.push(specifier.local.name);
			},
			CallExpression: check,
			ArrayExpression: check,
		};
	},
});

const COMMENT_PREFIX = /^\s*(?:PERF|EDGE_CASE|SAFETY):\s*\S/;
const SAFETY = /^\s*SAFETY:\s*\S/;
const DIRECTIVE = /^(?:\s*(?:@ts-|eslint-|oxlint-)|\/\s*<reference\b)/;
const VITE_IGNORE = /^\s*@vite-ignore\s*$/;
const JSDOC_TAG = /^\*[\s*]*@/;
const STATEMENT_CONTAINERS = ["Program", "BlockStatement", "StaticBlock", "ClassBody", "SwitchCase", "TSModuleBlock"];

type Assertion = ESTree.TSAsExpression | ESTree.TSTypeAssertion;

const commentPrefixesRule = defineRule({
	meta: {
		type: "suggestion",
		docs: {
			description:
				"A comment explains a non-obvious performance choice (`PERF:`), an edge case the code cannot show (`EDGE_CASE:`), or why the type assertion below it holds (`SAFETY:`).",
		},
		messages: {
			unprefixed: "Start this comment with `PERF:` for a non-obvious performance choice or `EDGE_CASE:` for an edge case the code cannot show, or remove it.",
			unjustified: "State why this assertion holds in a `SAFETY:` comment directly above it, inside its statement.",
			stray: "`SAFETY:` justifies only a type assertion directly below it, inside its statement: use `EDGE_CASE:` or remove it.",
		},
	},
	create(context) {
		// EDGE_CASE: JavaScript files carry their types in JSDoc tags.
		const javascript = /\.m?js$/.test(context.filename);
		const justified: number[] = [];
		const checkAssertion = (node: Assertion) => {
			const type = node.typeAnnotation;
			if (type.type === "TSTypeReference" && type.typeName.type === "Identifier" && type.typeName.name === "const") return;
			const count = justified.length;
			for (let current: ESTree.Node = node; ; current = current.parent) {
				for (const comment of context.sourceCode.getCommentsBefore(current)) if (SAFETY.test(comment.value)) justified.push(comment.start);
				if (STATEMENT_CONTAINERS.includes(current.parent.type)) break;
			}
			if (justified.length === count) context.report({ node, messageId: "unjustified" });
		};
		return {
			TSAsExpression: checkAssertion,
			TSTypeAssertion: checkAssertion,
			"Program:exit"() {
				const { text } = context.sourceCode;
				let previous: Comment | null = null;
				for (const comment of context.sourceCode.getAllComments()) {
					// EDGE_CASE: line comments alone on consecutive lines are one comment, so only the first line carries the prefix.
					const continued =
						previous?.type === "Line" &&
						comment.type === "Line" &&
						/^[^\S\n]*\n[^\S\n]*$/.test(text.slice(previous.end, comment.start)) &&
						text.slice(text.lastIndexOf("\n", previous.start) + 1, previous.start).trim() === "";
					const directive =
						comment.type === "Shebang" ||
						DIRECTIVE.test(comment.value) ||
						(comment.type === "Block" && VITE_IGNORE.test(comment.value)) ||
						(javascript && comment.type === "Block" && JSDOC_TAG.test(comment.value));
					// EDGE_CASE: a directive starts no run, so narration under it still needs a prefix.
					previous = directive ? null : comment;
					if (directive) continue;
					if (SAFETY.test(comment.value)) {
						if (!justified.includes(comment.start)) context.report({ node: comment, messageId: "stray" });
					} else if (!continued && !COMMENT_PREFIX.test(comment.value)) context.report({ node: comment, messageId: "unprefixed" });
				}
			},
		};
	},
});

const codeRulesPlugin = eslintCompatPlugin({
	meta: { name: "code-rules" },
	rules: {
		"no-array-copy-chains": noArrayCopyChainsRule,
		"comment-prefixes": commentPrefixesRule,
	},
});

export default codeRulesPlugin;
