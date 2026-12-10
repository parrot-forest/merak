package merak.examples.novelist;

import com.fasterxml.jackson.databind.node.ObjectNode;

/** 已确认设定与大纲、人物的复用边界；设定变化后必须重新设计。 */
final class StoryDesign {
    private StoryDesign() {}

    static boolean reusable(ObjectNode story) {
        if (story.path("refreshDesign").asBoolean()
                || !story.path("brief").isObject()
                || !story.path("brief").equals(story.path("designBasis"))) {
            return false;
        }
        var outline = story.path("outline");
        int chapters = story.path("brief").path("chapters").asInt();
        if (chapters < 1 || chapters > 12 || !outline.isArray() || outline.size() != chapters) {
            return false;
        }
        for (int index = 0; index < outline.size(); index++) {
            var chapter = outline.get(index);
            if (chapter.path("number").asInt() != index + 1
                    || chapter.path("title").asText().isBlank()
                    || chapter.path("summary").asText().isBlank()) {
                return false;
            }
        }
        var cast = story.path("cast");
        if (!cast.isArray() || cast.isEmpty() || cast.size() > 8) {
            return false;
        }
        for (var character : cast) {
            for (String field : new String[] {"name", "personality", "desire", "flaw"}) {
                if (character.path(field).asText().isBlank()) {
                    return false;
                }
            }
        }
        return true;
    }

    static void remember(ObjectNode target, ObjectNode story) {
        if (story.path("designBasis").isObject()) {
            target.set("designBasis", story.path("designBasis").deepCopy());
        } else {
            target.remove("designBasis");
        }
    }
}
